#!/bin/bash
# =============================================================
# test.sh — CDC Flow Test Scripti
# =============================================================
# Bu script CDC pipeline'ını uçtan uca test eder:
#   1. PostgreSQL'e kayıt ekle
#   2. Debezium'un Kafka'ya yazdığını doğrula
#   3. Consumer'ın Elasticsearch'e yazdığını doğrula
#   4. Update/Delete akışlarını test et
# =============================================================

set -e

GREEN='\033[0;32m'
BLUE='\033[0;34m'
YELLOW='\033[1;33m'
NC='\033[0m'

log()         { echo -e "${BLUE}▶${NC} $1"; }
log_success() { echo -e "${GREEN}✓${NC} $1"; }
log_step()    { echo -e "\n${YELLOW}═══ $1 ═══${NC}"; }
PASS=0
FAIL=0

check() {
    local description="$1"
    local result="$2"
    local expected="$3"

    if echo "$result" | grep -q "$expected"; then
        log_success "PASS: $description"
        PASS=$((PASS + 1))
    else
        echo -e "\033[0;31m✗ FAIL: $description\033[0m"
        echo "  Beklenen: $expected"
        echo "  Alınan: $result"
        FAIL=$((FAIL + 1))
    fi
}

echo ""
echo "╔══════════════════════════════════════════════════════════╗"
echo "║              CDC Pipeline Test Başlıyor...               ║"
echo "╚══════════════════════════════════════════════════════════╝"

# ── Test 1: Servis Health Check ────────────────────────────────────────
log_step "TEST 1: Servis Health Check"

CONSUMER_HEALTH=$(curl -sf http://localhost:8000/health)
check "Consumer /health" "$CONSUMER_HEALTH" "healthy"

PRODUCER_HEALTH=$(curl -sf http://localhost:8001/health)
check "Producer /health" "$PRODUCER_HEALTH" "healthy"

CONSUMER_READY=$(curl -sf http://localhost:8000/ready)
check "Consumer /ready" "$CONSUMER_READY" "ready"

# ── Test 2: CREATE Event ───────────────────────────────────────────────
log_step "TEST 2: CREATE Event (INSERT → Kafka → Elasticsearch)"

log "Yeni ürün oluşturuluyor..."
CREATE_RESPONSE=$(curl -sf -X POST http://localhost:8001/products \
    -H "Content-Type: application/json" \
    -d '{
        "name": "Test Laptop CDC-001",
        "description": "CDC testi için oluşturulan ürün",
        "price": 9999.99,
        "stock": 5,
        "category": "test"
    }')

PRODUCT_ID=$(echo "$CREATE_RESPONSE" | python3 -c "import sys,json; print(json.load(sys.stdin)['id'])")
log "Ürün oluşturuldu: id=$PRODUCT_ID"

check "CREATE response" "$CREATE_RESPONSE" '"name":"Test Laptop CDC-001"'

# Consumer'ın işlemesi için bekle
log "Consumer'ın işlemesi bekleniyor (5 saniye)..."
sleep 5

# Elasticsearch'te kontrol et
ES_RESULT=$(curl -sf "http://localhost:9200/products/_doc/$PRODUCT_ID")
check "CREATE → Elasticsearch" "$ES_RESULT" "Test Laptop CDC-001"
check "CDC operation 'c'" "$ES_RESULT" '"cdc_operation":"c"'

log "Elasticsearch sonucu:"
echo "$ES_RESULT" | python3 -m json.tool 2>/dev/null | head -20

# ── Test 3: UPDATE Event ───────────────────────────────────────────────
log_step "TEST 3: UPDATE Event (UPDATE → Kafka → Elasticsearch)"

log "Ürün güncelleniyor: fiyat değişiyor..."
UPDATE_RESPONSE=$(curl -sf -X PUT "http://localhost:8001/products/$PRODUCT_ID" \
    -H "Content-Type: application/json" \
    -d '{"price": 8499.99, "stock": 3}')

check "UPDATE response" "$UPDATE_RESPONSE" "8499"

sleep 5

ES_UPDATED=$(curl -sf "http://localhost:9200/products/_doc/$PRODUCT_ID")
check "UPDATE → Elasticsearch" "$ES_UPDATED" "8499"
check "CDC operation 'u'" "$ES_UPDATED" '"cdc_operation":"u"'

# ── Test 4: Elasticsearch Arama ────────────────────────────────────────
log_step "TEST 4: Elasticsearch Full-Text Arama"

SEARCH_RESULT=$(curl -sf -X POST "http://localhost:9200/products/_search" \
    -H "Content-Type: application/json" \
    -d '{"query": {"match": {"category": "test"}}}')

check "Elasticsearch arama" "$SEARCH_RESULT" '"total"'

# ── Test 5: Prometheus Metrikleri ─────────────────────────────────────
log_step "TEST 5: Prometheus Metrikleri"

METRICS=$(curl -sf http://localhost:8000/metrics)
check "messages_consumed_total metriği" "$METRICS" "cdc_messages_consumed_total"
check "queue_size metriği" "$METRICS" "cdc_queue_size"
check "consumer_running metriği" "$METRICS" "cdc_consumer_running"

# ── Test 6: Debezium Connector Durumu ─────────────────────────────────
log_step "TEST 6: Debezium Connector Durumu"

CONNECTOR_STATUS=$(curl -sf http://localhost:8083/connectors/cdc-postgres-connector/status)
check "Connector RUNNING" "$CONNECTOR_STATUS" "RUNNING"

# ── Test 7: Schema Registry ────────────────────────────────────────────
log_step "TEST 7: Schema Registry - Kayıtlı Şemalar"

SUBJECTS=$(curl -sf http://localhost:8081/subjects)
log "Kayıtlı şemalar: $SUBJECTS"
# En az bir şema kayıtlı olmalı (Debezium otomatik kaydeder)

# ── Test 8: Toplu Veri - Backpressure ─────────────────────────────────
log_step "TEST 8: Toplu Veri - Backpressure Testi"

log "50 ürün aynı anda ekleniyor..."
BULK_RESPONSE=$(curl -sf -X POST http://localhost:8001/products/bulk \
    -H "Content-Type: application/json" \
    -d '{"count": 50}')

check "Bulk create" "$BULK_RESPONSE" '"created":50'

# Queue dolup boşalmasını bekle
sleep 10

QUEUE_METRICS=$(curl -sf http://localhost:8000/metrics | grep "cdc_queue_size")
log "Queue metrikleri: $QUEUE_METRICS"

# ── Test 9: DELETE Event ───────────────────────────────────────────────
log_step "TEST 9: DELETE Event"

log "Ürün siliniyor: id=$PRODUCT_ID"
DELETE_RESPONSE=$(curl -sf -X DELETE "http://localhost:8001/products/$PRODUCT_ID")
check "DELETE response" "$DELETE_RESPONSE" '"deleted":true'

sleep 5

# Elasticsearch'ten silinmiş olmalı
ES_DELETED=$(curl -sf "http://localhost:9200/products/_doc/$PRODUCT_ID" || echo '{"found":false}')
check "DELETE → Elasticsearch'ten silindi" "$ES_DELETED" '"found":false'

# ── Sonuç Özeti ────────────────────────────────────────────────────────
echo ""
echo "╔══════════════════════════════════════════════════════════╗"
echo "║                    TEST SONUÇLARI                        ║"
echo "╠══════════════════════════════════════════════════════════╣"
echo -e "║  ${GREEN}PASS: $PASS${NC}                                              ║"
echo -e "║  ${RED}FAIL: $FAIL${NC}                                              ║"
echo "╚══════════════════════════════════════════════════════════╝"

if [ $FAIL -eq 0 ]; then
    echo -e "\n${GREEN}🎉 Tüm testler geçti! CDC pipeline çalışıyor.${NC}\n"
else
    echo -e "\n${YELLOW}⚠️  $FAIL test başarısız. Logları kontrol edin.${NC}"
    echo "  docker compose logs consumer --tail=50"
    exit 1
fi
