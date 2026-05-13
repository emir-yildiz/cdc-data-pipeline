"""
kafka_consumer.py — Async Kafka Consumer
==========================================
CDC eventlerini Kafka'dan okuyup işleyen ana consumer sınıfı.

Mimari:
                  Kafka Topic
                      │
                      ▼
              [Kafka Polling Loop]     ← Thread executor'da çalışır
                      │
                      ▼
              [Smart Deserializer]     ← JSON veya Avro otomatik algılar
                      │
                      ▼
              [asyncio.Queue]          ← Bounded queue (backpressure!)
                      │
                      ▼
              [Message Processor]      ← Async, batch işler
                      │
              ┌───────┴───────┐
              ▼               ▼
      [Elasticsearch]      [DLQ Topic]
                            (hatalı mesajlar)

Düzeltilen Hatalar:
-------------------
1. MAGIC BYTE 123:
   Debezium varsayılan olarak düz JSON gönderir ('{' = 0x7B = 123).
   AvroDeserializer Confluent wire formatı bekler (magic byte 0x00).
   _smart_deserialize() ile her mesaj önce kontrol edilir;
   Confluent formatıysa Avro, değilse JSON olarak parse edilir.

2. QUEUE'DA KAFKA_MSG EKSİKLİĞİ:
   _poll_loop → _process_loop → _flush_batch zincirinde kafka_msg
   doğru şekilde taşınmıyordu. Batch artık (product_event, kafka_msg)
   tuple'larını tutuyor; flush sonunda son kafka_msg commit ediliyor.

3. OTOMATIK COMMIT KAPALI — MANUEL COMMIT:
   enable.auto.commit=false ile offset'leri biz yönetiyoruz.
   Başarılı batch flush'tan SONRA commit yapılır; böylece hata
   durumunda mesajlar kaybolmaz.
"""

import json
import logging
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Optional

from confluent_kafka import Consumer, KafkaError, KafkaException, SerializingProducer
from confluent_kafka.schema_registry.avro import AvroSerializer, AvroDeserializer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.serialization import (
    StringSerializer,
    SerializationContext,
    MessageField,
    SerializationError,
)
import asyncio

from config import settings
from elasticsearch_writer import ElasticsearchWriter
from metrics import (
    consumer_running,
    dlq_messages_total,
    last_message_timestamp,
    message_processing_duration,
    messages_consumed_total,
    messages_failed_total,
    queue_size,
)

logger = logging.getLogger(__name__)

# Confluent Schema Registry wire formatının magic byte'ı
_CONFLUENT_MAGIC_BYTE = 0x00


class CDCConsumer:
    """
    Change Data Capture Kafka Consumer.

    İki asyncio task'ı paralel çalışır:
    1. _poll_loop: Kafka'dan mesaj okur → queue'ya koyar
    2. _process_loop: Queue'dan mesaj alır → işler → ES'e yazar
    """

    def __init__(self):
        # ── Schema Registry & Serdes ───────────────────────────
        self._schema_registry_client = SchemaRegistryClient(
            {"url": settings.schema_registry_url}
        )
        self._product_event_schema = self.load_avro_schema(
            settings.product_event_schema_path
        )
        self._dlq_schema = self.load_avro_schema(settings.dlq_event_schema_path)

        # Avro deserializer — sadece Confluent wire format mesajlar için kullanılır
        self._avro_deserializer = AvroDeserializer(
            self._schema_registry_client, self._product_event_schema
        )
        self._dlq_serializer = AvroSerializer(
            self._schema_registry_client, self._dlq_schema
        )

        # ── Kafka Consumer ─────────────────────────────────────
        self._consumer = Consumer(
            {
                "bootstrap.servers": settings.kafka_bootstrap_servers,
                "group.id": settings.kafka_group_id,
                # OTOMATİK COMMIT KAPALI → manuel commit yapacağız
                "enable.auto.commit": False,
                # Yeni consumer group için en baştan başla
                "auto.offset.reset": "earliest",
                "heartbeat.interval.ms": 3000,
                "session.timeout.ms": 30000,
            }
        )

        # ── DLQ Producer ───────────────────────────────────────
        self._dlq_producer = SerializingProducer(
            {
                "bootstrap.servers": settings.kafka_bootstrap_servers,
                "key.serializer": StringSerializer("utf_8"),
                "value.serializer": self._dlq_serializer,
                "acks": "all",
            }
        )

        # Bounded queue — backpressure mekanizması
        self._queue: asyncio.Queue = asyncio.Queue(maxsize=settings.queue_max_size)

        self._running = False
        self._executor = ThreadPoolExecutor(
            max_workers=1, thread_name_prefix="kafka-poller"
        )

        logger.info(
            f"CDCConsumer hazır | topic={settings.kafka_topic} | "
            f"group={settings.kafka_group_id} | queue_max={settings.queue_max_size}"
        )

    # ──────────────────────────────────────────────────────────────
    # FIX 1: Smart deserializer — JSON veya Avro otomatik algılar
    # ──────────────────────────────────────────────────────────────
    def "_smart_deserialize"(self, raw: bytes, ctx: SerializationContext) -> dict:
        """
        Mesaj formatını magic byte'a göre otomatik algılar:
        - 0x00 (Confluent wire format) → Avro deserializer
        - 0x7B ('{', ASCII 123) veya diğerleri → düz JSON

        Debezium varsayılan olarak JSON gönderir. Schema Registry
        entegrasyonu yapılmadığı sürece magic byte 123 gelir.
        """
        if not raw:
            raise ValueError("Boş mesaj payload'ı")

        if raw[0] == _CONFLUENT_MAGIC_BYTE:
            # Confluent Schema Registry Avro formatı
            return self._avro_deserializer(raw, ctx)

        # Düz JSON (Debezium default)
        try:
            return json.loads(raw.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
            raise ValueError(
                f"Ne Avro ne de JSON olarak parse edilemedi "
                f"(magic byte={raw[0]:#04x}): {exc}"
            ) from exc

    @staticmethod
    def _decode_debezium_decimal(value: str, scale: int = 2) -> float:
        """
        Debezium DECIMAL alanlarını float'a çevirir.
        Debezium PostgreSQL DECIMAL/NUMERIC tiplerini base64 encoded
        big-endian signed integer olarak gönderir.

        Örnek: 'Bt3Q' → base64 decode → 450000 → 450000 / 100 → 4500.0
        """
        import base64
        raw = base64.b64decode(value)
        unscaled = int.from_bytes(raw, byteorder='big', signed=True)
        return round(unscaled / (10 ** scale), scale)

    @staticmethod
    def _transform_after(after: dict) -> dict:
        """
        Debezium'dan gelen 'after' dict'ini ES'e yazılabilir formata dönüştürür.
        Şu an sadece DECIMAL → float dönüşümü yapıyor.
        Gerekirse buraya başka alan dönüşümleri eklenebilir.
        """
        doc = dict(after)
        if isinstance(doc.get('price'), str):
            try:
                doc['price'] = CDCConsumer._decode_debezium_decimal(doc['price'], scale=2)
            except Exception as e:
                logger.warning(f"price decode hatası: {doc.get('price')!r} → {e}")
                doc['price'] = None
        return doc

    @staticmethod
    def load_avro_schema(schema_path: str) -> str:
        with open(schema_path, "r", encoding="utf-8") as f:
            return f.read()

    # ──────────────────────────────────────────────────────────────
    # Start / Lifecycle
    # ──────────────────────────────────────────────────────────────
    async def start(self) -> None:
        self._consumer.subscribe([settings.kafka_topic])
        logger.info(f"Topic subscribe: {settings.kafka_topic}")

        self._running = True
        consumer_running.set(1)

        async with ElasticsearchWriter() as es_writer:
            poll_task = asyncio.create_task(self._poll_loop(), name="kafka-poll")
            process_task = asyncio.create_task(
                self._process_loop(es_writer), name="message-processor"
            )
            logger.info("Consumer başladı: poll_loop + process_loop çalışıyor")

            try:
                done, pending = await asyncio.wait(
                    [poll_task, process_task],
                    return_when=asyncio.FIRST_EXCEPTION,
                )
                for task in done:
                    if task.exception():
                        logger.error(
                            f"Task hatası ({task.get_name()}): {task.exception()}"
                        )
                for task in pending:
                    task.cancel()
                    try:
                        await task
                    except asyncio.CancelledError:
                        pass
            except asyncio.CancelledError:
                logger.info("Consumer iptal edildi, graceful shutdown başlıyor...")
            finally:
                await self._shutdown()

    # ──────────────────────────────────────────────────────────────
    # Poll loop
    # ──────────────────────────────────────────────────────────────
    async def _poll_loop(self) -> None:
        """
        Kafka'dan mesaj okuyup queue'ya koyan döngü.

        FIX 1 burada uygulanıyor: _smart_deserialize ile JSON/Avro
        ayrımı yapılır.

        FIX 2 burada uygulanıyor: queue'ya hem product_event hem de
        kafka_msg (confluent_kafka.Message) birlikte konulur.
        Bu sayede _flush_batch doğru mesajı commit edebilir.
        """
        loop = asyncio.get_running_loop()

        while self._running:
            msg = await loop.run_in_executor(
                self._executor,
                lambda: self._consumer.poll(timeout=1.0),
            )

            if msg is None:
                continue

            if msg.error():
                error = msg.error()
                if error.code() == KafkaError._PARTITION_EOF:
                    logger.debug(f"Partition sonu: {msg.topic()}[{msg.partition()}]")
                    continue
                logger.error(f"Kafka hatası: {error}")
                raise KafkaException(error)

            raw = msg.value()
            ctx = SerializationContext(msg.topic(), MessageField.VALUE)

            try:
                product_event = self._smart_deserialize(raw, ctx)
                # FIX 2: kafka_msg'i de queue'ya ekle
                await self._queue.put({"value": product_event, "msg": msg})

            except Exception as exc:
                error_type = (
                    "FORMAT_MISMATCH"
                    if "magic byte" in str(exc).lower()
                    else "DESERIALIZATION_ERROR"
                )
                logger.error(
                    f"Deserializasyon hatası [{error_type}] "
                    f"topic={msg.topic()} offset={msg.offset()}: {exc}",
                    exc_info=True,
                )
                await self._send_to_dlq(
                    source_topic=msg.topic(),
                    partition=msg.partition(),
                    offset=msg.offset(),
                    error_type=error_type,
                    error_message=str(exc),
                    payload=raw or b"",
                )
                # Hatalı mesajı commit et; bir sonrakine geç
                self._consumer.commit(message=msg, asynchronous=False)

            queue_size.set(self._queue.qsize())

    # ──────────────────────────────────────────────────────────────
    # Process loop
    # ──────────────────────────────────────────────────────────────
    async def _process_loop(self, es_writer: ElasticsearchWriter) -> None:
        """
        Queue'dan mesaj alıp batch işleyen döngü.

        FIX 2 burada tamamlanıyor: batch artık (product_event, kafka_msg)
        tuple'larını tutuyor. _flush_batch'e ikisi birlikte gönderilir.
        """
        # batch: List[Tuple[dict, confluent_kafka.Message]]
        batch: list = []
        batch_start = time.monotonic()

        while self._running or not self._queue.empty():
            try:
                msg_data = await asyncio.wait_for(
                    self._queue.get(),
                    timeout=settings.batch_timeout_seconds,
                )
                product_event = msg_data["value"]
                kafka_msg = msg_data["msg"]

                # FIX 2: kafka_msg'i tuple olarak sakla
                batch.append((product_event, kafka_msg))
                queue_size.set(self._queue.qsize())

            except asyncio.TimeoutError:
                if batch:
                    await self._flush_batch(batch, es_writer)
                    batch = []
                    batch_start = time.monotonic()
                continue

            batch_full = len(batch) >= settings.batch_size
            batch_timeout = (
                time.monotonic() - batch_start
            ) >= settings.batch_timeout_seconds

            if batch_full or batch_timeout:
                await self._flush_batch(batch, es_writer)
                batch = []
                batch_start = time.monotonic()

        if batch:
            logger.info(f"Son batch flush: {len(batch)} mesaj")
            await self._flush_batch(batch, es_writer)

    # ──────────────────────────────────────────────────────────────
    # Flush batch
    # ──────────────────────────────────────────────────────────────
    async def _flush_batch(
        self,
        messages: list,  # List[Tuple[dict, confluent_kafka.Message]]
        es_writer: ElasticsearchWriter,
    ) -> None:
        """
        Batch'i doğrudan Elasticsearch'e yazar ve offset'i commit eder.
        product_event dict'leri dönüşüm olmadan bulk_upsert'e iletilir.
        """
        docs_to_index = []
        docs_to_delete = []
        last_kafka_msg = None  # commit için gerçek Message nesnesi

        for product_event, kafka_msg in messages:
            start = time.monotonic()

            if product_event:
                # Debezium schema+payload wrapper'ı varsa payload'ı aç
                envelope = product_event.get("payload") or product_event

                # op alanı payload içinde
                operation = envelope.get("op", "unknown")
                messages_consumed_total.labels(
                    topic=kafka_msg.topic(),
                    operation=operation,
                ).inc()

                if operation == "d":
                    # Delete: ürün verisi "before" alanında
                    before = envelope.get("before") or {}
                    if before.get("id"):
                        docs_to_delete.append(before["id"])
                else:
                    # Create / update / snapshot: veri "after" alanında
                    after = envelope.get("after")
                    if after and after.get("id"):
                        docs_to_index.append(self._transform_after(after))
                    else:
                        logger.warning(f"after alanı boş veya id yok, atlandı: op={operation}")

            message_processing_duration.observe(time.monotonic() - start)
            last_kafka_msg = kafka_msg

        if docs_to_index:
            success, errors = await es_writer.bulk_upsert(docs_to_index)
            logger.info(f"Batch yazıldı: {success} başarılı, {errors} hatalı")

        for product_id in docs_to_delete:
            await es_writer.handle_delete(product_id)
            logger.info(f"Silindi: product_id={product_id}")

        # Tüm batch işlendikten SONRA commit
        if last_kafka_msg is not None:
            self._consumer.commit(message=last_kafka_msg, asynchronous=False)
            logger.debug(
                f"Offset commit: {last_kafka_msg.topic()}"
                f"[{last_kafka_msg.partition()}]@{last_kafka_msg.offset()}"
            )

    # ──────────────────────────────────────────────────────────────
    # DLQ
    # ──────────────────────────────────────────────────────────────
    async def _send_to_dlq(
        self,
        source_topic: str,
        partition: int,
        offset: int,
        error_type: str,
        error_message: str,
        payload: bytes,
        key: Optional[bytes] = None,
    ) -> None:
        dlq_message = {
            "original_topic": source_topic,
            "original_partition": partition,
            "original_offset": offset,
            "original_key": key,
            "original_value": payload,
            "error_message": error_message,
            "error_type": error_type,
            "failed_at": int(time.time() * 1000),
            "retry_count": 0,
        }
        try:
            loop = asyncio.get_event_loop()
            await loop.run_in_executor(
                None,
                lambda: self._dlq_producer.produce(
                    topic=settings.dlq_topic,
                    key=str(offset),
                    value=dlq_message,
                ),
            )
            self._dlq_producer.poll(0)
            dlq_messages_total.inc()
            logger.warning(
                f"Zehirli mesaj DLQ'ya atıldı: "
                f"Topic={source_topic}, Offset={offset}, Type={error_type}"
            )
        except Exception as exc:
            logger.error(
                f"DLQ gönderimi başarısız: {exc}. "
                f"Şema ve Dictionary alanlarını kontrol edin."
            )

    # ──────────────────────────────────────────────────────────────
    # Shutdown
    # ──────────────────────────────────────────────────────────────
    async def _shutdown(self) -> None:
        logger.info("Graceful shutdown başlıyor...")
        self._running = False

        try:
            await asyncio.wait_for(self._wait_for_queue_empty(), timeout=30.0)
        except asyncio.TimeoutError:
            logger.warning("Queue 30 saniyede boşalmadı, zorla kapatılıyor")

        self._dlq_producer.flush(timeout=5)
        self._consumer.close()
        self._executor.shutdown(wait=False)
        consumer_running.set(0)
        logger.info("Graceful shutdown tamamlandı")

    async def _wait_for_queue_empty(self) -> None:
        while not self._queue.empty():
            await asyncio.sleep(0.1)

    def request_shutdown(self) -> None:
        logger.info("Shutdown istendi")
        self._running = False
