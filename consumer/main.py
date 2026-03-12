"""
main.py — Consumer Servis Giriş Noktası
==========================================
FastAPI ve Kafka consumer'ı birlikte çalıştırır.

FastAPI iki amaçla kullanılıyor:
1. Health/Readiness endpoint'leri — Kubernetes/Docker health check için
2. /metrics endpoint'i — Prometheus scraping için

Consumer asyncio tabanlı, FastAPI da asyncio tabanlı.
İkisini aynı event loop'ta çalıştırmak için lifespan kullanıyoruz.

Servis Başlangıç Sırası:
startup → consumer başlar (arka planda)
         → FastAPI endpoint'leri aktif olur
         → /ready true döner
         → Prometheus scraping başlar

Servis Kapanış Sırası:
SIGTERM → FastAPI lifespan çıkar
        → consumer.request_shutdown() çağrılır
        → Queue boşalana kadar beklenir
        → Offset'ler commit edilir
        → Bağlantılar kapatılır
"""

import asyncio
import logging
import signal
import sys
from contextlib import asynccontextmanager

import uvicorn
from fastapi import FastAPI
from fastapi.responses import PlainTextResponse, JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from config import settings
from kafka_consumer import CDCConsumer
from metrics import consumer_running, queue_size

# ── Logging Yapılandırması ────────────────────────────────────────────────
logging.basicConfig(
    level=getattr(logging, settings.log_level.upper()),
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)

# ── Global Consumer İnstance ─────────────────────────────────────────────
consumer: CDCConsumer | None = None
consumer_task: asyncio.Task | None = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    """
    FastAPI lifespan: servis başlarken ve kapanırken çalışır.

    yield'den önce: startup kodu
    yield'den sonra: shutdown kodu
    """
    global consumer, consumer_task

    logger.info("Consumer servisi başlatılıyor...")

    # Consumer'ı oluştur
    consumer = CDCConsumer()

    # Consumer'ı arka planda başlat
    # create_task ile ana event loop'u bloklamıyoruz
    consumer_task = asyncio.create_task(
        consumer.start(),
        name="cdc-consumer"
    )

    logger.info("Consumer servisi hazır, HTTP endpoint'leri aktif")

    # ─── Burada FastAPI çalışır ───────────────────────────────────
    yield
    # ─────────────────────────────────────────────────────────────

    # Shutdown kodu
    logger.info("Servis kapatılıyor...")

    if consumer:
        consumer.request_shutdown()

    if consumer_task:
        try:
            await asyncio.wait_for(consumer_task, timeout=35.0)
        except asyncio.TimeoutError:
            logger.warning("Consumer task zaman aşımı, iptal ediliyor")
            consumer_task.cancel()

    logger.info("Servis kapatıldı")


# ── FastAPI Uygulaması ────────────────────────────────────────────────────
app = FastAPI(
    title="CDC Consumer Service",
    description="PostgreSQL CDC eventlerini Kafka'dan okuyup Elasticsearch'e yazar",
    version="1.0.0",
    lifespan=lifespan,
)


@app.get("/health")
async def health_check() -> JSONResponse:
    """
    Liveness probe: servisin ayakta olup olmadığını kontrol eder.

    Docker/Kubernetes bu endpoint'i sürekli çağırır.
    Hata dönerse container restart edilir.
    """
    return JSONResponse(
        content={
            "status": "healthy",
            "service": "cdc-consumer",
        },
        status_code=200
    )


@app.get("/ready")
async def readiness_check() -> JSONResponse:
    """
    Readiness probe: servisin trafik almaya hazır olup olmadığını kontrol eder.

    Consumer çalışmıyorsa 503 döneriz → load balancer trafik yönlendirmez.
    Bu "health" ile farkı: health=yaşıyor mu, ready=iş yapabilir mi
    """
    is_running = consumer_running._value.get() == 1

    if not is_running:
        return JSONResponse(
            content={
                "status": "not_ready",
                "reason": "consumer_not_running",
            },
            status_code=503
        )

    return JSONResponse(
        content={
            "status": "ready",
            "consumer_running": True,
            "queue_size": int(queue_size._value.get()),
            "queue_max_size": settings.queue_max_size,
        },
        status_code=200
    )


@app.get("/metrics")
async def metrics_endpoint() -> PlainTextResponse:
    """
    Prometheus metrics endpoint.

    Prometheus bu URL'yi düzenli aralıklarla ziyaret eder (scraping).
    prometheus_client.generate_latest() tüm metrikleri Prometheus
    text formatında döndürür.

    Örnek çıktı:
        # HELP cdc_messages_consumed_total Kafka'dan okunan mesaj sayısı
        # TYPE cdc_messages_consumed_total counter
        cdc_messages_consumed_total{operation="u",topic="..."} 42.0
    """
    return PlainTextResponse(
        content=generate_latest(),
        media_type=CONTENT_TYPE_LATEST,
    )


@app.get("/status")
async def status() -> JSONResponse:
    """
    Debug endpoint: consumer'ın detaylı durumunu gösterir.
    Production'da bu endpoint'i auth arkasına almanız gerekir.
    """
    return JSONResponse(content={
        "service": "cdc-consumer",
        "config": {
            "kafka_topic": settings.kafka_topic,
            "kafka_group_id": settings.kafka_group_id,
            "dlq_topic": settings.dlq_topic,
            "queue_max_size": settings.queue_max_size,
            "batch_size": settings.batch_size,
            "elasticsearch_index": settings.elasticsearch_index,
        },
        "runtime": {
            "consumer_running": consumer_running._value.get() == 1,
            "queue_size": int(queue_size._value.get()),
        }
    })


# ── Signal Handler ────────────────────────────────────────────────────────
def handle_shutdown_signal(signum, frame):
    """
    SIGTERM ve SIGINT sinyallerini yakalar (Ctrl+C veya docker stop).
    Consumer'a graceful shutdown isteği gönderir.
    """
    logger.info(f"Sinyal alındı: {signal.Signals(signum).name}")
    if consumer:
        consumer.request_shutdown()
    sys.exit(0)


signal.signal(signal.SIGTERM, handle_shutdown_signal)
signal.signal(signal.SIGINT, handle_shutdown_signal)


if __name__ == "__main__":
    # Doğrudan çalıştırma: python main.py
    uvicorn.run(
        app="main:app",
        host="0.0.0.0",
        port=settings.app_port,
        log_level=settings.log_level.lower(),
        # reload=False production'da
    )
