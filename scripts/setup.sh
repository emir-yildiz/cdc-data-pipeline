#!/bin/bash
# =============================================================
# setup.sh — Proje Kurulum Scripti
# =============================================================
# Bu script şunları yapar:
# 1. Tüm servislerin ayağa kalkmasını bekler
# 2. Debezium connector'ı Kafka Connect'e kaydeder
# 3. Elasticsearch index'inin hazır olduğunu doğrular
# 4. İlk test verilerini üretir
#
# Kullanım: bash scripts/setup.sh
# =============================================================

set -e  # Hata olursa dur

# ── Renk kodları (terminal çıktısını güzelleştirmek için) ──────────────
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'  # No Color

log_info()    { echo -e "${BLUE}[INFO]${NC} $1"; }
log_success() { echo -e "${GREEN}[OK]${NC}   $1"; }
log_warn()    { echo -e "${YELLOW}[WARN]${NC} $1"; }
log_error()   { echo -e "${RED}[ERROR]${NC} $1"; }

# ── Servis Hazır Mı Kontrolü ───────────────────────────────────────────
wait_for_service() {
    local service_name="$1"
    local url="$2"
    local max_attempts="${3:-30}"
    local attempt=0

    log_info "$service_name bekleniyor: $url"

    while [ $attempt -lt $max_attempts ]; do
        if curl -sf "$url" > /dev/null 2>&1; then
            log_success "$service_name hazır!"
            return 0
        fi
        attempt=$((attempt + 1))
        echo -n "."
        sleep 3
    done

    log_error "$service_name $((max_attempts * 3)) saniyede hazır olmadı!"
    return 1
}

echo ""
echo "╔══════════════════════════════════════════════════════════╗"
echo "║        CDC Pipeline Kurulum Başlıyor...                  ║"
echo "╚══════════════════════════════════════════════════════════╝"
echo ""

# ── 1. Docker Compose'u Başlat ─────────────────────────────────────────
log_info "Docker Compose başlatılıyor..."
docker compose up -d

echo ""
log_info "Servislerin ayağa kalkması bekleniyor..."

# ── 2. Servisleri Bekle ────────────────────────────────────────────────
wait_for_service "Kafka"           "http://localhost:9092"            20 || true
wait_for_service "Schema Registry" "http://localhost:8081/subjects"   30
wait_for_service "Debezium"        "http://localhost:8083/connectors" 40
wait_for_service "Elasticsearch"   "http://localhost:9200"            30
wait_for_service "Producer"        "http://localhost:8001/health"     30
wait_for_service "Consumer"        "http://localhost:8000/health"     30

# ── 3. Debezium Connector'ı Kaydet ─────────────────────────────────────
echo ""
log_info "Debezium PostgreSQL connector kaydediliyor..."

# Connector zaten varsa önce sil
EXISTING=$(curl -sf http://localhost:8083/connectors/cdc-postgres-connector 2>/dev/null || echo "")
if [ -n "$EXISTING" ]; then
    log_warn "Mevcut connector siliniyor..."
    curl -sf -X DELETE http://localhost:8083/connectors/cdc-postgres-connector
    sleep 2
fi

# Connector'ı kaydet
RESPONSE=$(curl -sf \
    -X POST http://localhost:8083/connectors \
    -H "Content-Type: application/json" \
    -d @debezium/connector-config.json)

if echo "$RESPONSE" | grep -q '"name"'; then
    log_success "Debezium connector kaydedildi!"
else
    log_error "Connector kaydedilemedi: $RESPONSE"
    exit 1
fi

# ── 4. Connector Durumunu Kontrol Et ───────────────────────────────────
sleep 5
log_info "Connector durumu kontrol ediliyor..."
STATUS=$(curl -sf http://localhost:8083/connectors/cdc-postgres-connector/status)
echo "$STATUS" | python3 -m json.tool 2>/dev/null || echo "$STATUS"

# ── 5. Test Verisi Üret ────────────────────────────────────────────────
echo ""
log_info "Test verisi üretiliyor..."

# 10 adet ürün ekle
curl -sf -X POST http://localhost:8001/products/bulk \
    -H "Content-Type: application/json" \
    -d '{"count": 10}' | python3 -m json.tool

# ── 6. Özet ───────────────────────────────────────────────────────────
echo ""
echo "╔══════════════════════════════════════════════════════════╗"
echo "║                  KURULUM TAMAMLANDI!                     ║"
echo "╠══════════════════════════════════════════════════════════╣"
echo "║  Servis URL'leri:                                        ║"
echo "║  • Producer API:   http://localhost:8001                 ║"
echo "║  • Consumer API:   http://localhost:8000                 ║"
echo "║  • Grafana:        http://localhost:3000 (admin/admin)   ║"
echo "║  • Prometheus:     http://localhost:9090                 ║"
echo "║  • Elasticsearch:  http://localhost:9200                 ║"
echo "║  • Kafka Connect:  http://localhost:8083                 ║"
echo "║  • Schema Registry: http://localhost:8081                ║"
echo "╚══════════════════════════════════════════════════════════╝"
echo ""
log_info "CDC flow'unu test etmek için: bash scripts/test.sh"
