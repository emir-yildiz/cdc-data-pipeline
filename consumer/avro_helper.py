"""
avro_helper.py — Avro Serializasyon/Deserializasyon
=======================================================
Schema Registry ile entegre Avro mesaj işleme.

Schema Registry Nasıl Çalışır?
--------------------------------
1. Producer mesaj göndermeden önce şemayı Registry'ye kaydeder
2. Registry şemaya bir integer ID atar (örn: 42)
3. Producer her mesajın başına 5 byte ekler:
   - 1 byte: magic byte (0x00)
   - 4 byte: schema ID (big-endian integer)
4. Geri kalan bytes: Avro-encode edilmiş veri

Consumer deserialize ederken:
1. İlk 5 byte'ı okur → schema ID'yi öğrenir
2. Registry'den bu ID'nin şemasını çeker (cache'lenir)
3. Avro şema ile veriyi decode eder → Python dict

Bu yaklaşımın avantajları:
- Şema her mesajda taşınmaz → %99 daha küçük mesajlar
- Şema evrimi: eski consumer yeni şemayı anlayabilir (backward compat)
- Merkezi şema yönetimi
"""

import io
import struct
import logging
from typing import Any, Optional
import requests
import fastavro

logger = logging.getLogger(__name__)

# Schema Registry'den çekilen şemalar bellekte cache'lenir
# Her mesajda HTTP isteği atmayı önler
_schema_cache: dict[int, Any] = {}


def _get_schema_from_registry(schema_id: int, registry_url: str) -> Any:
    """
    Schema Registry'den şema çeker ve cache'ler.

    Args:
        schema_id: Mesajın başındaki 4 byte'dan gelen ID
        registry_url: Schema Registry adresi

    Returns:
        fastavro ile parse edilmiş şema nesnesi
    """
    # Cache'de varsa HTTP isteği atmaya gerek yok
    if schema_id in _schema_cache:
        return _schema_cache[schema_id]

    # Cache'de yoksa Registry'ye sor
    url = f"{registry_url}/schemas/ids/{schema_id}"
    logger.debug(f"Şema çekiliyor: {url}")

    response = requests.get(url, timeout=5)
    response.raise_for_status()

    # Registry JSON döndürür, içinde "schema" key'i string JSON içerir
    schema_str = response.json()["schema"]

    # fastavro ile parse et - sonraki decode işlemleri için hazır hale getirir
    parsed_schema = fastavro.parse_schema(
        fastavro.schema.parse_schema(
            __import__("json").loads(schema_str)
        )
    )

    # Cache'e ekle
    _schema_cache[schema_id] = parsed_schema
    logger.info(f"Şema cache'lendi: ID={schema_id}")

    return parsed_schema


def deserialize_avro(raw_bytes: bytes, registry_url: str) -> Optional[dict]:
    """
    Confluent Avro formatındaki bytes'ı Python dict'e dönüştürür.

    Confluent wire format:
    ┌──────────┬──────────────┬─────────────────────────┐
    │ 0x00     │  Schema ID   │    Avro Encoded Data    │
    │ (1 byte) │  (4 bytes)   │    (remaining bytes)    │
    └──────────┴──────────────┴─────────────────────────┘

    Args:
        raw_bytes: Kafka'dan gelen ham bytes
        registry_url: Şema çekilecek Registry URL'i

    Returns:
        Deserialize edilmiş dict veya None (tombstone mesajlar için)
    """
    # Tombstone mesaj: Kafka'da silme olayı null value ile gelir
    if raw_bytes is None:
        logger.debug("Tombstone mesaj alındı (null value)")
        return None

    # En az 5 byte olmalı (1 magic + 4 schema_id)
    if len(raw_bytes) < 5:
        raise ValueError(f"Geçersiz Avro mesajı: {len(raw_bytes)} byte (minimum 5 gerekli)")

    # Magic byte kontrolü — Confluent formatı 0x00 ile başlar
    magic_byte = raw_bytes[0]
    if magic_byte != 0:
        raise ValueError(f"Geçersiz magic byte: {magic_byte} (0x00 bekleniyor)")

    # Schema ID'yi çıkar (byte 1-4, big-endian unsigned int)
    schema_id = struct.unpack(">I", raw_bytes[1:5])[0]

    # Şemayı Registry'den al (veya cache'den)
    schema = _get_schema_from_registry(schema_id, registry_url)

    # Avro veriyi decode et (byte 5'ten itibaren)
    avro_data = raw_bytes[5:]
    reader = io.BytesIO(avro_data)

    # fastavro ile decode → Python dict
    record = fastavro.schemaless_reader(reader, schema)

    return record


def serialize_avro(data: dict, schema_id: int, schema: Any) -> bytes:
    """
    Python dict'i Confluent Avro formatına serialize eder.
    DLQ'ya mesaj yazmak için kullanılır.

    Args:
        data: Serialize edilecek dict
        schema_id: Kullanılacak şema ID'si
        schema: fastavro parse edilmiş şema

    Returns:
        Confluent wire format bytes
    """
    # Avro encode
    buffer = io.BytesIO()
    fastavro.schemaless_writer(buffer, schema, data)
    avro_bytes = buffer.getvalue()

    # Confluent wire format: magic byte + schema_id + avro data
    header = struct.pack(">bI", 0, schema_id)  # b=signed byte, I=unsigned int

    return header + avro_bytes
