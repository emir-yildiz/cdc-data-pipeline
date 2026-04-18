"""
config.py — Consumer Servisi Konfigürasyonu
==========================================
Tüm ayarlar environment variable'lardan okunur.
Bu pattern'in avantajı: aynı kodu farklı ortamlarda (dev/prod)
farklı config ile çalıştırabilirsiniz.

Pydantic BaseSettings kullanıyoruz çünkü:
- Otomatik tip dönüşümü yapar (string "100" → int 100)
- Eksik zorunlu variable'lar için hata fırlatır
- .env dosyasından da okuyabilir
"""

from pydantic_settings import BaseSettings
from pydantic import Field


class Settings(BaseSettings):
    # ─── Kafka Ayarları ───────────────────────────────────────────
    kafka_bootstrap_servers: str = Field(
        default="localhost:9092",
        description="Kafka broker adresi"
    )
    kafka_group_id: str = Field(
        default="cdc-consumer-group",
        description="Consumer group ID - aynı group'taki consumer'lar yükü paylaşır"
    )
    kafka_topic: str = Field(
        default="cdc_db.public.products",
        description="Dinlenecek ana topic - Debezium {server}.{schema}.{table} formatında oluşturur"
    )
    dlq_topic: str = Field(
        default="cdc_db.public.products.dlq",
        description="Dead Letter Queue topic'i - hatalı mesajlar buraya gider"
    )

    # ─── Schema Registry Ayarları ─────────────────────────────────
    schema_registry_url: str = Field(
        default="http://localhost:8081",
        description="Confluent Schema Registry URL'i - Avro şemalarını buradan çeker"
    )

    # ─── Elasticsearch Ayarları ───────────────────────────────────
    elasticsearch_url: str = Field(
        default="http://localhost:9200",
        description="Elasticsearch cluster URL'i"
    )
    elasticsearch_index: str = Field(
        default="products",
        description="Verilerin yazılacağı Elasticsearch index adı"
    )

    # ─── Queue Ayarları (Backpressure) ────────────────────────────
    queue_max_size: int = Field(
        default=100,
        description=(
            "asyncio.Queue maksimum boyutu. "
            "Bu değeri aştığında consumer yavaşlar (backpressure). "
            "Elasticsearch yavaş ise queue dolar, consumer Kafka'dan "
            "okumayı duraksatır. Bu OOM'u önler."
        )
    )

    # ─── Batch İşleme Ayarları ────────────────────────────────────
    batch_size: int = Field(
        default=10,
        description="Elasticsearch'e tek seferde yazılacak kayıt sayısı"
    )
    batch_timeout_seconds: float = Field(
        default=2.0,
        description="Batch dolmasa bile bu süre sonunda flush edilir"
    )
    product_event_schema_path: str = "schemas/product_event.avsc"
    dlq_event_schema_path: str = "schemas/dlq_event.avsc"
    # ─── Uygulama Ayarları ────────────────────────────────────────
    log_level: str = Field(default="INFO")
    app_port: int = Field(default=8000, description="FastAPI port")

    class Config:
        # .env dosyasından da okuyabilir
        env_file = ".env"
        env_file_encoding = "utf-8"


# Singleton instance - diğer modüller bu nesneyi import eder
settings = Settings()
