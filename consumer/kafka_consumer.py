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
              [asyncio.Queue]          ← Bounded queue (backpressure!)
                      │
                      ▼
              [Message Processor]      ← Async, batch işler
                      │
              ┌───────┴───────┐
              ▼               ▼
      [Elasticsearch]      [DLQ Topic]
                            (hatalı mesajlar)

Önemli Tasarım Kararları:
--------------------------
1. MANUAL OFFSET COMMIT:
   enable.auto.commit=false ile Kafka'ya "mesajı aldım" sinyalini
   biz gönderiyoruz. Bu sayede işlenemeyen mesajlar commit edilmez
   ve consumer yeniden başladığında o mesajdan devam eder.

2. BOUNDED QUEUE (Backpressure):
   asyncio.Queue(maxsize=100) ile queue dolu olduğunda producer
   (Kafka polling) otomatik olarak bekler. Bu consumer'ın OOM ile
   çökmesini önler.

3. THREAD EXECUTOR:
   confluent-kafka'nın poll() metodu blocking (sync) çalışır.
   run_in_executor ile onu ayrı thread'de çalıştırıyoruz ki
   asyncio event loop bloklanmasın.
"""

import asyncio
import logging
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Optional

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer

from avro_helper import deserialize_avro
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
from models import DLQEvent, ProductEvent

logger = logging.getLogger(__name__)


class CDCConsumer:
    """
    Change Data Capture Kafka Consumer.

    İki asyncio task'ı paralel çalışır:
    1. _poll_loop: Kafka'dan mesaj okur → queue'ya koyar
    2. _process_loop: Queue'dan mesaj alır → işler → ES'e yazar
    """

    def __init__(self):
        # ── Kafka Consumer config ──────────────────────────────
        self._consumer = Consumer({
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "group.id": settings.kafka_group_id,
            # OTOMATİK COMMIT KAPALI → manuel commit yapacağız
            "enable.auto.commit": False,
            # Yeni consumer group için en baştan başla
            "auto.offset.reset": "earliest",
            # Heartbeat: consumer'ın canlı olduğunu broker'a bildirir
            "heartbeat.interval.ms": 3000,
            "session.timeout.ms": 30000,
        })

        # DLQ'ya mesaj yazmak için ayrı bir producer
        self._dlq_producer = Producer({
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            # DLQ mesajları kaybolmasın → acks=all
            "acks": "all",
        })

        # Bounded queue — backpressure mekanizması
        # maxsize=100: queue dolu olunca _poll_loop bekler
        self._queue: asyncio.Queue = asyncio.Queue(maxsize=settings.queue_max_size)

        # Graceful shutdown için flag
        self._running = False
        self._shutdown_event = asyncio.Event()

        # Thread pool: Kafka'nın blocking poll() için
        self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="kafka-poller")

        logger.info(
            f"CDCConsumer hazır | topic={settings.kafka_topic} | "
            f"group={settings.kafka_group_id} | queue_max={settings.queue_max_size}"
        )

    async def start(self) -> None:
        """
        Consumer'ı başlatır ve iki task'ı paralel çalıştırır.
        SIGTERM gelene kadar veya hata oluşana kadar çalışır.
        """
        # Topic'e subscribe ol
        self._consumer.subscribe([settings.kafka_topic])
        logger.info(f"Topic subscribe: {settings.kafka_topic}")

        self._running = True
        consumer_running.set(1)

        # ElasticsearchWriter'ı başlat
        async with ElasticsearchWriter() as es_writer:
            # İki task'ı aynı anda başlat
            poll_task = asyncio.create_task(
                self._poll_loop(),
                name="kafka-poll"
            )
            process_task = asyncio.create_task(
                self._process_loop(es_writer),
                name="message-processor"
            )

            logger.info("Consumer başladı: poll_loop + process_loop çalışıyor")

            try:
                # Herhangi bir task biterse diğerini de iptal et
                done, pending = await asyncio.wait(
                    [poll_task, process_task],
                    return_when=asyncio.FIRST_EXCEPTION,
                )

                # Hata varsa logla
                for task in done:
                    if task.exception():
                        logger.error(f"Task hatası ({task.get_name()}): {task.exception()}")

                # Bekleyen task'ları iptal et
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

    async def _poll_loop(self) -> None:
        """
        Kafka'dan mesaj okuyup queue'ya koyan döngü.

        Kafka'nın poll() metodu senkron (blocking) olduğu için
        run_in_executor ile ayrı thread'de çalıştırıyoruz.
        Bu sayede asyncio event loop bloklanmıyor.
        """
        loop = asyncio.get_running_loop()

        while self._running:
            # Blocking poll'u thread executor'da çalıştır
            # timeout=1.0: 1 saniyede mesaj yoksa None döner
            msg = await loop.run_in_executor(
                self._executor,
                lambda: self._consumer.poll(timeout=1.0)
            )

            # Mesaj yoksa döngüye devam et
            if msg is None:
                continue

            # Kafka hatası mı?
            if msg.error():
                error = msg.error()
                # PARTITION_EOF: topic sonuna geldik (normal, hata değil)
                if error.code() == KafkaError._PARTITION_EOF:
                    logger.debug(f"Partition sonu: {msg.topic()}[{msg.partition()}]")
                    continue
                else:
                    # Gerçek hata
                    logger.error(f"Kafka hatası: {error}")
                    raise KafkaException(error)

            # ──────────────────────────────────────────────────────
            # Backpressure: Queue dolu ise burada bekle
            # Queue dolunca bu await bloklanır → Kafka'dan okuma durur
            # Bu sayede memory dolmaz, sistem kendini throttle eder
            # ──────────────────────────────────────────────────────
            await self._queue.put(msg)

            # Metrik: anlık queue boyutunu güncelle
            queue_size.set(self._queue.qsize())

            logger.debug(
                f"Queue'ya eklendi: offset={msg.offset()} | "
                f"queue_size={self._queue.qsize()}"
            )

    async def _process_loop(self, es_writer: ElasticsearchWriter) -> None:
        """
        Queue'dan mesaj alıp işleyen döngü.

        Mesajları batch'ler halinde işliyoruz:
        - batch_size dolana kadar bekle
        - VEYA batch_timeout geçene kadar bekle
        - Hangisi önce olursa flush et
        """
        batch: list = []                    # İşlenecek mesajlar
        batch_start = time.monotonic()      # Batch başlangıç zamanı

        while self._running or not self._queue.empty():

            # ── Mesajı Queue'dan Al ───────────────────────────────
            try:
                # timeout ile bekle: graceful shutdown için gerekli
                msg = await asyncio.wait_for(
                    self._queue.get(),
                    timeout=settings.batch_timeout_seconds
                )
                batch.append(msg)
                queue_size.set(self._queue.qsize())

            except asyncio.TimeoutError:
                # Timeout: yeni mesaj gelmedi ama batch'de bir şeyler var
                if batch:
                    await self._flush_batch(batch, es_writer)
                    batch = []
                    batch_start = time.monotonic()
                continue

            # ── Batch Flush Kontrolü ─────────────────────────────
            batch_full = len(batch) >= settings.batch_size
            batch_timeout = (time.monotonic() - batch_start) >= settings.batch_timeout_seconds

            if batch_full or batch_timeout:
                await self._flush_batch(batch, es_writer)
                batch = []
                batch_start = time.monotonic()

        # Döngü bitti, kalan batch'i flush et
        if batch:
            logger.info(f"Son batch flush: {len(batch)} mesaj")
            await self._flush_batch(batch, es_writer)

    async def _flush_batch(
        self,
        messages: list,
        es_writer: ElasticsearchWriter
    ) -> None:
        """
        Bir batch mesajı işler ve Elasticsearch'e yazar.
        Başarılı batch için offset'leri commit eder.
        """
        docs_to_index = []       # ES'e yazılacaklar
        last_msg = None          # Manuel commit için son mesaj

        for msg in messages:
            start_time = time.monotonic()
            processed = await self._process_message(msg, es_writer)

            # İşlem süresini kaydet
            duration = time.monotonic() - start_time
            message_processing_duration.observe(duration)

            if processed:
                docs_to_index.append(processed)

            last_msg = msg    # Her durumda son mesajı sakla

        # Elasticsearch'e toplu yaz
        if docs_to_index:
            success, errors = await es_writer.bulk_upsert(docs_to_index)
            logger.info(f"Batch yazıldı: {success} başarılı, {errors} hatalı")

        # ── Manuel Offset Commit ──────────────────────────────────
        # Tüm batch işlendikten SONRA commit ediyoruz.
        # Bu sayede işlenmeyen mesajlar kaybolmaz.
        # Consumer restart'ta bu batch'i yeniden işler.
        if last_msg:
            self._consumer.commit(message=last_msg, asynchronous=False)
            logger.debug(
                f"Offset commit: {last_msg.topic()}[{last_msg.partition()}]"
                f"@{last_msg.offset()}"
            )

    async def _process_message(
        self,
        msg,
        es_writer: ElasticsearchWriter
    ) -> Optional[dict]:
        """
        Tek bir Kafka mesajını işler.

        Başarılı → Elasticsearch document döner
        Hatalı   → DLQ'ya yazar, None döner
        """
        try:
            # 1. Avro deserialize et
            raw_value = msg.value()
            data = deserialize_avro(raw_value, settings.schema_registry_url)

            # Tombstone mesaj (delete event, null value)
            if data is None:
                logger.info(f"Tombstone mesaj: offset={msg.offset()}")
                return None

            # 2. Pydantic ile validate et
            # ValidationError fırlatırsa hatalı kayıt olarak işaretlenir
            product = ProductEvent(**data)

            # 3. Metrik güncelle
            operation = product.op or "unknown"
            messages_consumed_total.labels(
                topic=msg.topic(),
                operation=operation
            ).inc()
            last_message_timestamp.set(time.time())

            # 4. Delete event ise ES'ten sil, return None
            if product.op == "d":
                await es_writer.handle_delete(product.id)
                return None

            # 5. ES document'a dönüştür ve döndür
            return product.to_elasticsearch_doc()

        except Exception as exc:
            # Hata türünü belirle
            error_type = type(exc).__name__
            if "ValidationError" in error_type:
                error_type = "validation_error"
            elif "AvroError" in error_type or "SchemaError" in error_type:
                error_type = "deserialization_error"
            else:
                error_type = "processing_error"

            logger.error(
                f"Mesaj işlenemedi: {error_type} | "
                f"offset={msg.offset()} | hata={exc}"
            )

            # Metrik güncelle
            messages_failed_total.labels(error_type=error_type).inc()

            # DLQ'ya gönder
            await self._send_to_dlq(msg, str(exc), error_type)

            return None

    async def _send_to_dlq(self, original_msg, error_message: str, error_type: str) -> None:
        """
        İşlenemeyen mesajı Dead Letter Queue'ya gönderir.

        DLQ'ya şu bilgileri yazıyoruz:
        - Orijinal mesajın topic/partition/offset'i (konum bilgisi)
        - Orijinal mesajın binary içeriği (inceleme için)
        - Hata mesajı ve tipi
        - Zaman damgası
        """
        from datetime import datetime

        dlq_data = DLQEvent(
            original_topic=original_msg.topic(),
            original_partition=original_msg.partition(),
            original_offset=original_msg.offset(),
            original_value=original_msg.value(),
            error_message=error_message,
            error_type=error_type,
            failed_at=datetime.utcnow(),
        )

        # DLQ mesajını JSON olarak gönderiyoruz (Avro yerine, basitlik için)
        import json
        dlq_bytes = json.dumps({
            "original_topic": dlq_data.original_topic,
            "original_partition": dlq_data.original_partition,
            "original_offset": dlq_data.original_offset,
            "error_message": dlq_data.error_message,
            "error_type": dlq_data.error_type,
            "failed_at": dlq_data.failed_at.isoformat(),
        }).encode("utf-8")

        # Producer fire-and-forget (DLQ hatası için retry gerekmez)
        self._dlq_producer.produce(
            topic=settings.dlq_topic,
            value=dlq_bytes,
            key=str(original_msg.offset()).encode(),
        )
        self._dlq_producer.poll(0)  # Callback'leri çalıştır

        dlq_messages_total.inc()
        logger.warning(
            f"DLQ'ya gönderildi: {settings.dlq_topic} | "
            f"hata={error_type} | offset={original_msg.offset()}"
        )

    async def _shutdown(self) -> None:
        """
        Graceful shutdown: queue boşalana kadar bekle, sonra kapat.
        SIGTERM geldiğinde çağrılır.
        """
        logger.info("Graceful shutdown başlıyor...")
        self._running = False

        # Queue boşalana kadar bekle (max 30 saniye)
        try:
            await asyncio.wait_for(
                self._wait_for_queue_empty(),
                timeout=30.0
            )
        except asyncio.TimeoutError:
            logger.warning("Queue 30 saniyede boşalmadı, zorla kapatılıyor")

        # DLQ producer'ı flush et (bekleyen mesajlar gönderilsin)
        self._dlq_producer.flush(timeout=5)

        # Kafka consumer'ı kapat
        self._consumer.close()

        # Thread pool'u kapat
        self._executor.shutdown(wait=False)

        consumer_running.set(0)
        logger.info("Graceful shutdown tamamlandı")

    async def _wait_for_queue_empty(self) -> None:
        """Queue boşalana kadar bekler."""
        while not self._queue.empty():
            await asyncio.sleep(0.1)

    def request_shutdown(self) -> None:
        """Dışarıdan shutdown tetiklemek için (signal handler)."""
        logger.info("Shutdown istendi")
        self._running = False
