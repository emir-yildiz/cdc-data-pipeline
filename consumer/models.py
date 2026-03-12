"""
models.py — Pydantic Veri Modelleri
=====================================
Consumer'ın işlediği mesajları validate etmek için Pydantic modelleri.

Neden Pydantic?
- Avro deserialize ettikten sonra Python dict'e dönüşür
- Bu dict'i Pydantic modeline geçirince otomatik validation yapılır
- Hatalı veri gelirse ValidationError fırlatır → DLQ'ya gider
- Type annotation'lar sayesinde IDE desteği ve okunabilirlik artar

Debezium ExtractNewRecordState transform sonrası gelen "unwrapped" format.
"""

from datetime import datetime
from decimal import Decimal
from typing import Optional
from pydantic import BaseModel, Field, field_validator
import logging

logger = logging.getLogger(__name__)


class ProductEvent(BaseModel):
    """
    Products tablosundan gelen CDC event'inin Python modeli.

    Avro'dan deserialize edilen dict bu modele geçirilir.
    Validation başarısız olursa ValidationError fırlatılır.
    """

    # Zorunlu alanlar
    id: int = Field(description="Ürün ID'si")
    name: str = Field(min_length=1, max_length=255, description="Ürün adı")
    price: Decimal = Field(ge=0, description="Fiyat 0'dan küçük olamaz")
    stock: int = Field(ge=0, description="Stok negatif olamaz")

    # Opsiyonel alanlar
    description: Optional[str] = None
    category: Optional[str] = None
    is_active: bool = True
    created_at: Optional[datetime] = None
    updated_at: Optional[datetime] = None

    # Debezium metadata alanları (__ ile başlar)
    op: Optional[str] = Field(
        default=None,
        alias="__op",
        description="c=create, u=update, d=delete, r=read"
    )
    table: Optional[str] = Field(default=None, alias="__table")
    source_ts_ms: Optional[int] = Field(default=None, alias="__source_ts_ms")

    @field_validator("op")
    @classmethod
    def validate_op(cls, v: Optional[str]) -> Optional[str]:
        """Debezium operation kodunu doğrular."""
        valid_ops = {"c", "u", "d", "r", None}
        if v not in valid_ops:
            raise ValueError(f"Geçersiz operation kodu: {v}. Beklenen: {valid_ops}")
        return v

    @field_validator("price", mode="before")
    @classmethod
    def parse_price(cls, v) -> Decimal:
        """
        Avro'da fiyat bytes olarak gelir (decimal logical type).
        Farklı formatlara karşı esnek parse ediyoruz.
        """
        if isinstance(v, bytes):
            # Avro decimal → Python Decimal dönüşümü
            return Decimal(int.from_bytes(v, "big", signed=True)) / Decimal("100")
        if isinstance(v, (int, float, str)):
            return Decimal(str(v))
        return v

    def to_elasticsearch_doc(self) -> dict:
        """
        Bu modeli Elasticsearch'e yazılabilir dict'e dönüştürür.
        Alias'lı alanları normalize eder, meta alanları ayırır.
        """
        return {
            "id": self.id,
            "name": self.name,
            "description": self.description,
            "price": float(self.price),
            "stock": self.stock,
            "category": self.category,
            "is_active": self.is_active,
            "created_at": self.created_at.isoformat() if self.created_at else None,
            "updated_at": self.updated_at.isoformat() if self.updated_at else None,
            # CDC metadata - hangi operasyon olduğunu sakla
            "cdc_operation": self.op,
            "cdc_table": self.table,
            "cdc_source_ts_ms": self.source_ts_ms,
            # Elasticsearch'e ne zaman yazıldığı
            "indexed_at": datetime.utcnow().isoformat(),
        }

    model_config = {
        # Alias'lı alanları (__op, __table) kullanabilmek için
        "populate_by_name": True,
    }


class DLQEvent(BaseModel):
    """
    Dead Letter Queue'ya yazılan hata kaydı.
    İşlenemeyen mesajlar hata bilgisiyle birlikte DLQ'ya gider.
    """
    original_topic: str
    original_partition: int
    original_offset: int
    original_value: Optional[bytes] = None
    error_message: str
    error_type: str    # validation_error | deserialization_error | processing_error
    failed_at: datetime = Field(default_factory=datetime.utcnow)
    retry_count: int = 0
