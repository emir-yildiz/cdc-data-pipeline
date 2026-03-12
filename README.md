# 🔄 CDC Pipeline — PostgreSQL → Kafka (Avro) → Elasticsearch

Python, Kafka ve Avro ile Change Data Capture (CDC) öğretici projesi.

## 🏗️ Mimari

```
┌─────────────────────────────────────────────────────────────────────┐
│                        CDC PIPELINE                                  │
│                                                                      │
│  ┌──────────┐    WAL    ┌──────────┐   Avro   ┌─────────────────┐  │
│  │PostgreSQL│──────────▶│ Debezium │─────────▶│  Kafka Topic    │  │
│  │          │  Logical  │(Connect) │          │  (Avro+Schema   │  │
│  │products  │  Replication         │          │   Registry)     │  │
│  │orders    │           └──────────┘          └────────┬────────┘  │
│  └──────────┘                                          │           │
│       ▲                                                │           │
│       │                                                ▼           │
│  ┌────┴─────┐                                 ┌───────────────────┐│
│  │ Producer │                                 │   Python Consumer ││
│  │(FastAPI) │                                 │                   ││
│  │/products │                                 │  asyncio.Queue    ││
│  └──────────┘                                 │  (bounded=100)    ││
│                                               │       │           ││
│  ┌──────────────┐  scrape  ┌──────────────┐  │       ▼           ││
│  │   Grafana    │◀─────────│  Prometheus  │◀─│  /metrics         ││
│  │  :3000       │          │  :9090       │  │       │           ││
│  └──────────────┘          └──────────────┘  │       ▼           ││
│                                               │ Elasticsearch     ││
│                                               │  bulk upsert      ││
│                                               └───────────────────┘│
└─────────────────────────────────────────────────────────────────────┘
```

## 📂 Klasör Yapısı

```
cdc-project/
│
├── docker-compose.yml          # Tüm servisler burada tanımlı
│
├── postgres/
│   └── init.sql                # Tablo tanımları, test verisi, WAL ayarları
│
├── debezium/
│   └── connector-config.json   # PostgreSQL → Kafka connector ayarları
│
├── schemas/
│   ├── product_event.avsc      # Avro şeması: products CDC event'i
│   └── dlq_event.avsc          # Avro şeması: Dead Letter Queue event'i
│
├── consumer/                   # 🐍 Python Kafka Consumer Servisi
│   ├── main.py                 # FastAPI + lifespan yönetimi
│   ├── kafka_consumer.py       # Ana consumer logic (asyncio)
│   ├── avro_helper.py          # Schema Registry + Avro deserialize
│   ├── elasticsearch_writer.py # Async bulk yazma
│   ├── models.py               # Pydantic validasyon modelleri
│   ├── metrics.py              # Prometheus metrikleri
│   ├── config.py               # Environment variable konfigürasyonu
│   ├── requirements.txt
│   └── Dockerfile
│
├── producer/                   # 🐍 Test Verisi Üretici Servisi
│   ├── main.py                 # FastAPI + PostgreSQL async yazma
│   ├── config.py
│   ├── requirements.txt
│   └── Dockerfile
│
├── monitoring/
│   ├── prometheus/
│   │   └── prometheus.yml      # Scrape konfigürasyonu
│   └── grafana/
│       └── provisioning/
│           ├── datasources/    # Prometheus datasource
│           └── dashboards/     # CDC dashboard (otomatik yükler)
│
└── scripts/
    ├── setup.sh                # İlk kurulum scripti
    └── test.sh                 # Uçtan uca test scripti
```

## 🔑 Temel Kavramlar

### CDC (Change Data Capture) Nedir?
Veritabanındaki her değişikliği (INSERT/UPDATE/DELETE) gerçek zamanlı
olarak yakalamak demektir. Debezium, PostgreSQL'in WAL (Write-Ahead Log)
kayıtlarını okuyarak bu değişiklikleri Kafka'ya event olarak gönderir.

### Avro vs JSON
| Özellik       | JSON          | Avro           |
|---------------|---------------|----------------|
| Boyut         | Büyük (~500B) | Küçük (~50B)   |
| Şema          | Her mesajda   | Registry'de    |
| Tip güvenliği | Zayıf         | Güçlü          |
| Performans    | Yavaş parse   | Hızlı binary   |

### Schema Registry Çalışma Prensibi
```
Producer:
  1. Şemayı Registry'ye kaydet → ID: 42
  2. Mesajı Avro encode et
  3. [0x00][42][avro_data] şeklinde gönder

Consumer:
  1. İlk 5 byte'ı oku → schema_id=42
  2. Registry'den şema #42'yi çek (cache'le)
  3. Avro decode et → Python dict
```

### Backpressure Nasıl Çalışır?
```python
# bounded queue oluştur
queue = asyncio.Queue(maxsize=100)

# _poll_loop: Kafka okur, queue'ya koyar
await queue.put(msg)  # queue dolunca BURASI BEKLER

# _process_loop: queue'dan alır, ES'e yazar
msg = await queue.get()  # mesaj yoksa BURASI BEKLER
```

### Manual Offset Commit
```
Kafka:  [msg1] [msg2] [msg3] [msg4]
                              ↑
                         committed offset

Otomatik commit: msg3 işlenirken crash → msg3 kaybolur
Manuel commit:   msg3 işlendikten SONRA commit → crash durumunda msg3'ten devam
```

## 🚀 Hızlı Başlangıç

```bash
# 1. Tüm servisleri başlat
docker compose up -d

# 2. Servislerin hazır olmasını bekle (2-3 dakika)
bash scripts/setup.sh

# 3. CDC flow'unu test et
bash scripts/test.sh
```

## 🌐 Servis URL'leri

| Servis | URL | Açıklama |
|--------|-----|----------|
| Producer API | http://localhost:8001/docs | Swagger UI |
| Consumer API | http://localhost:8000/docs | Swagger UI |
| Grafana | http://localhost:3000 | admin/admin |
| Prometheus | http://localhost:9090 | Metrikler |
| Elasticsearch | http://localhost:9200 | Veri deposu |
| Kafka Connect | http://localhost:8083 | Debezium |
| Schema Registry | http://localhost:8081 | Avro şemalar |

## 🔍 Debezium Event Örneği

PostgreSQL'de bir UPDATE yapıldığında Debezium şu event'i üretir:

```json
{
  "before": {
    "id": 1, "name": "Laptop", "price": 4500.00
  },
  "after": {
    "id": 1, "name": "Laptop", "price": 4200.00
  },
  "source": {
    "connector": "postgresql",
    "db": "cdc_db",
    "table": "products",
    "op": "u",
    "ts_ms": 1699000000000
  }
}
```

**ExtractNewRecordState transform sonrası (unwrapped):**
```json
{
  "id": 1,
  "name": "Laptop",
  "price": 4200.00,
  "__op": "u",
  "__table": "products",
  "__source_ts_ms": 1699000000000
}
```

## 🐛 Hata Ayıklama

### Logları görüntüle
```bash
docker compose logs consumer -f     # Consumer logları
docker compose logs debezium -f     # Debezium logları
docker compose logs kafka -f        # Kafka logları
```

### Connector durumu
```bash
curl http://localhost:8083/connectors/cdc-postgres-connector/status | python3 -m json.tool
```

### Kayıtlı Avro şemaları
```bash
curl http://localhost:8081/subjects
curl http://localhost:8081/subjects/cdc_db.public.products-value/versions/latest
```

### Kafka topic mesajlarını gör
```bash
docker exec cdc_kafka kafka-console-consumer \
    --bootstrap-server localhost:29092 \
    --topic cdc_db.public.products \
    --from-beginning \
    --max-messages 5
```

### DLQ'yu kontrol et
```bash
docker exec cdc_kafka kafka-console-consumer \
    --bootstrap-server localhost:29092 \
    --topic cdc_db.public.products.dlq \
    --from-beginning
```

### Elasticsearch'te arama
```bash
# Tüm ürünler
curl http://localhost:9200/products/_search?pretty

# ID ile
curl http://localhost:9200/products/_doc/1?pretty

# Kategori filtresi
curl -X POST http://localhost:9200/products/_search?pretty \
    -H "Content-Type: application/json" \
    -d '{"query": {"term": {"category": "electronics"}}}'
```

## ❌ Sık Karşılaşılan Hatalar

### 1. Debezium connector FAILED durumda
```bash
# Nedeni göster
curl http://localhost:8083/connectors/cdc-postgres-connector/status

# Çözüm: Connector'ı yeniden başlat
curl -X POST http://localhost:8083/connectors/cdc-postgres-connector/restart

# PostgreSQL replication slot'unu sıfırla (gerekirse)
docker exec cdc_postgres psql -U cdc_user -d cdc_db \
    -c "SELECT pg_drop_replication_slot('debezium_slot');"
```

### 2. Consumer Elasticsearch'e yazamıyor
```bash
# ES cluster sağlığını kontrol et
curl http://localhost:9200/_cluster/health?pretty

# Index var mı?
curl http://localhost:9200/_cat/indices?v
```

### 3. Avro deserialization hatası
```bash
# Schema Registry'yi kontrol et
curl http://localhost:8081/subjects

# Consumer loglarında schema_id'yi bul
docker compose logs consumer | grep "schema_id"
```

### 4. Memory dolması / OOM
Queue boyutunu küçültün:
```yaml
# docker-compose.yml
environment:
  QUEUE_MAX_SIZE: "50"    # 100'den 50'ye indir
  BATCH_SIZE: "5"         # Batch boyutunu küçült
```

## 📊 Prometheus Sorguları (Grafana için)

```promql
# İşleme hızı (mesaj/saniye)
rate(cdc_messages_consumed_total[1m])

# Elasticsearch p95 yazma süresi
histogram_quantile(0.95, rate(cdc_elasticsearch_batch_duration_seconds_bucket[5m]))

# Hata oranı
rate(cdc_messages_failed_total[5m])

# Queue doluluk yüzdesi
cdc_queue_size / 100 * 100
```

## 🧹 Temizlik

```bash
# Servisleri durdur
docker compose down

# Verileri de sil
docker compose down -v
```
