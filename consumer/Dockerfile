# ─────────────────────────────────────────────────────────────────────────
# Consumer Servisi Dockerfile
# Multi-stage build: build aşamasında geliştirme araçları yükle,
# final image'da sadece çalışma zamanı bağımlılıkları olsun
# ─────────────────────────────────────────────────────────────────────────

FROM python:3.11-slim as base

# Sistem bağımlılıkları
# librdkafka-dev: confluent-kafka C extension için gerekli
RUN apt-get update && apt-get install -y \
    librdkafka-dev \
    curl \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Önce sadece requirements kopyala (Docker layer cache için)
# requirements değişmezse pip install tekrar çalışmaz → hızlı build
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Uygulama kodunu kopyala
COPY . .

COPY schemas/ ./schemas/

# Port dışa aç
EXPOSE 8000

# Non-root kullanıcı (güvenlik best practice)
RUN useradd -m -u 1000 appuser && chown -R appuser:appuser /app
USER appuser

# Health check: Docker'ın container'ı izlemesi için
HEALTHCHECK --interval=10s --timeout=5s --start-period=30s --retries=3 \
    CMD curl -f http://localhost:8000/health || exit 1

# Uygulama başlatma komutu
CMD ["python", "main.py"]
