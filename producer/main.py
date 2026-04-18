"""
producer/main.py — Test Verisi Üretici Servisi
================================================
Bu servis CDC flow'unu test etmek için PostgreSQL'e veri yazar.
Gerçek üretimde bu servis olmaz — uygulamanız kendi veritabanı
işlemlerini yapar ve Debezium otomatik yakalar.

Buradaki "producer" ismi biraz yanıltıcı:
- Kafka'ya doğrudan yazmıyor
- PostgreSQL'e yazıyor
- Debezium PostgreSQL'i dinleyerek Kafka'ya yazıyor
- Yani dolaylı producer

Endpoint'ler:
  POST /products           → Yeni ürün ekle
  PUT  /products/{id}      → Ürün güncelle
  DELETE /products/{id}    → Ürün sil
  POST /products/bulk      → Toplu ürün ekle (stres testi)
  GET  /health             → Liveness
  GET  /ready              → Readiness
"""

import asyncio
import logging
import random
from contextlib import asynccontextmanager
from decimal import Decimal
from typing import Optional

import asyncpg
import uvicorn
from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field
from pydantic_settings import BaseSettings

# ── Config ───────────────────────────────────────────────────────────────
class Settings(BaseSettings):
    database_url: str = "postgresql://cdc_user:cdc_password@localhost:5432/cdc_db"
    log_level: str = "INFO"
    app_port: int = 8001

    class Config:
        env_file = ".env"

settings = Settings()

# ── Logging ──────────────────────────────────────────────────────────────
logging.basicConfig(
    level=getattr(logging, settings.log_level.upper()),
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)

# ── Request/Response Modelleri ────────────────────────────────────────────
class ProductCreate(BaseModel):
    name: str = Field(min_length=1, max_length=255)
    description: Optional[str] = None
    price: Decimal = Field(gt=0)
    stock: int = Field(ge=0)
    category: Optional[str] = None
    is_active: bool = True


class ProductUpdate(BaseModel):
    name: Optional[str] = None
    description: Optional[str] = None
    price: Optional[Decimal] = Field(default=None, gt=0)
    stock: Optional[int] = Field(default=None, ge=0)
    category: Optional[str] = None
    is_active: Optional[bool] = None


class BulkCreateRequest(BaseModel):
    count: int = Field(default=10, ge=1, le=1000)


# ── Database Connection Pool ──────────────────────────────────────────────
db_pool: asyncpg.Pool | None = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global db_pool

    # Startup: veritabanı bağlantı havuzu oluştur
    logger.info("Veritabanı bağlantı havuzu oluşturuluyor...")
    db_pool = await asyncpg.create_pool(
        dsn=settings.database_url,
        min_size=2,    # Minimum 2 bağlantı hazırda beklesin
        max_size=10,   # Maksimum 10 eşzamanlı bağlantı
    )
    logger.info("Producer servisi hazır")

    yield

    # Shutdown: havuzu kapat
    if db_pool:
        await db_pool.close()
    logger.info("Producer servisi kapatıldı")


# ── FastAPI App ───────────────────────────────────────────────────────────
app = FastAPI(
    title="CDC Producer (Test Data Generator)",
    description="PostgreSQL'e veri yazarak CDC flow'unu test eder",
    version="1.0.0",
    lifespan=lifespan,
)


@app.get("/health")
async def health():
    return {"status": "healthy", "service": "cdc-producer"}


@app.get("/ready")
async def ready():
    if db_pool is None:
        return JSONResponse({"status": "not_ready"}, status_code=503)
    try:
        # DB bağlantısını test et
        async with db_pool.acquire() as conn:
            await conn.fetchval("SELECT 1")
        return {"status": "ready", "database": "connected"}
    except Exception as e:
        return JSONResponse({"status": "not_ready", "error": str(e)}, status_code=503)


@app.post("/products", status_code=201)
async def create_product(product: ProductCreate) -> dict:
    """
    Yeni ürün ekler. Debezium bu INSERT'i yakalayıp
    Kafka'ya 'op: c' (create) event'i olarak gönderir.
    """
    async with db_pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            INSERT INTO products (name, description, price, stock, category, is_active)
            VALUES ($1, $2, $3, $4, $5, $6)
            RETURNING *
            """,
            product.name,
            product.description,
            float(product.price),
            product.stock,
            product.category,
            product.is_active,
        )

    result = dict(row)
    logger.info(f"Ürün eklendi: id={result['id']}, name={result['name']}")
    return result


@app.put("/products/{product_id}")
async def update_product(product_id: int, product: ProductUpdate) -> dict:
    """
    Ürün günceller. Debezium bu UPDATE'i 'op: u' olarak yakalar.
    before/after değerlerini içerir (biz unwrap ettik, sadece after geliyor).
    """
    # Sadece gönderilen alanları güncelle
    updates = {k: v for k, v in product.model_dump().items() if v is not None}

    if not updates:
        raise HTTPException(status_code=400, detail="Güncellenecek alan yok")

    # Dinamik SQL oluştur
    set_clauses = ", ".join(f"{k} = ${i+2}" for i, k in enumerate(updates.keys()))
    values = [float(v) if isinstance(v, Decimal) else v for v in updates.values()]

    async with db_pool.acquire() as conn:
        row = await conn.fetchrow(
            f"UPDATE products SET {set_clauses} WHERE id = $1 RETURNING *",
            product_id,
            *values,
        )

    if not row:
        raise HTTPException(status_code=404, detail=f"Ürün bulunamadı: {product_id}")

    result = dict(row)
    logger.info(f"Ürün güncellendi: id={product_id}, değişen={list(updates.keys())}")
    return result


@app.delete("/products/{product_id}")
async def delete_product(product_id: int) -> dict:
    """
    Ürün siler. Debezium bu DELETE'i 'op: d' olarak yakalar.
    Consumer Elasticsearch'ten de siler.
    """
    async with db_pool.acquire() as conn:
        row = await conn.fetchrow(
            "DELETE FROM products WHERE id = $1 RETURNING id, name",
            product_id
        )

    if not row:
        raise HTTPException(status_code=404, detail=f"Ürün bulunamadı: {product_id}")

    logger.info(f"Ürün silindi: id={product_id}")
    return {"deleted": True, "id": product_id, "name": row["name"]}


@app.post("/products/bulk")
async def bulk_create_products(request: BulkCreateRequest) -> dict:
    """
    Toplu ürün ekler. Consumer'ı ve backpressure mekanizmasını
    test etmek için kullanılır.

    Birden fazla ürün aynı anda eklenince:
    - Kafka topic'te birden çok mesaj birikir
    - Consumer queue'ya koyar (bounded queue devreye girer)
    - Batch halinde Elasticsearch'e yazar
    """
    categories = ["electronics", "accessories", "software", "hardware", "peripherals"]
    adjectives = ["Pro", "Ultra", "Lite", "Max", "Plus", "Neo"]
    nouns = ["Widget", "Gadget", "Device", "Tool", "Module", "Component"]

    products = []
    async with db_pool.acquire() as conn:
        # asyncpg ile batch insert
        async with conn.transaction():
            for i in range(request.count):
                name = f"{random.choice(adjectives)} {random.choice(nouns)} {random.randint(100, 999)}"
                row = await conn.fetchrow(
                    """
                    INSERT INTO products (name, description, price, stock, category)
                    VALUES ($1, $2, $3, $4, $5)
                    RETURNING id, name
                    """,
                    name,
                    f"Test ürünü #{i+1}",
                    round(random.uniform(10.0, 5000.0), 2),
                    random.randint(0, 500),
                    random.choice(categories),
                )
                products.append({"id": row["id"], "name": row["name"]})

    logger.info(f"Toplu ekleme: {request.count} ürün")
    return {"created": request.count, "products": products[:5], "total": len(products)}


@app.get("/products")
async def list_products(limit: int = 20, offset: int = 0) -> dict:
    """Mevcut ürünleri listeler."""
    async with db_pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT * FROM products ORDER BY id DESC LIMIT $1 OFFSET $2",
            limit, offset
        )
        total = await conn.fetchval("SELECT COUNT(*) FROM products")

    return {
        "total": total,
        "products": [dict(r) for r in rows]
    }


@app.get("/metrics")
async def metrics():
    if db_pool is None:
        return {"active_connections": 0, "status": "not_initialized"}

    # Pool'un o anki toplam boyutunu ve boşta bekleyen bağlantıları alabiliriz
    return {
        "current_pool_size": db_pool.get_size(),
        "free_connections": db_pool.get_idle_size(),
        "status": "ok"
    }


if __name__ == "__main__":
    uvicorn.run(
        app="main:app",
        host="0.0.0.0",
        port=settings.app_port,
        log_level=settings.log_level.lower(),
    )
