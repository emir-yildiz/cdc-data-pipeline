"""
metrics.py — Prometheus Metrikleri
=====================================
Consumer'ın durumunu izlemek için Prometheus counter/gauge/histogram'ları.

Metrikler /metrics endpoint'i üzerinden Prometheus tarafından scrape edilir.
Grafana bu verileri görselleştirir.

Metrik tipleri:
- Counter: sadece artar (toplam işlenen mesaj sayısı gibi)
- Gauge: artar/azalır (queue boyutu, consumer lag gibi)
- Histogram: dağılım (işlem süresi gibi)
"""

from prometheus_client import Counter, Gauge, Histogram


# ─── Counter Metrikleri ────────────────────────────────────────────────────
# Counter'lar sadece artar, restart'ta sıfırlanır

# Toplam işlenen mesaj sayısı - operation tipine göre label'lıyoruz
messages_consumed_total = Counter(
    name="cdc_messages_consumed_total",
    documentation="Kafka'dan okunan toplam mesaj sayısı",
    labelnames=["topic", "operation"],  # label ile aynı metriği farklı dimension'da izleyebiliriz
)

# Elasticsearch'e başarıyla yazılan kayıt sayısı
messages_indexed_total = Counter(
    name="cdc_messages_indexed_total",
    documentation="Elasticsearch'e yazılan toplam kayıt sayısı",
    labelnames=["index", "operation"],
)

# Hata sayacı - hata tipine göre ayrı izliyoruz
messages_failed_total = Counter(
    name="cdc_messages_failed_total",
    documentation="İşlenemeyen mesaj sayısı",
    labelnames=["error_type"],  # validation_error, deserialization_error, processing_error
)

# DLQ'ya gönderilen mesaj sayısı
dlq_messages_total = Counter(
    name="cdc_dlq_messages_total",
    documentation="Dead Letter Queue'ya gönderilen mesaj sayısı",
)


# ─── Gauge Metrikleri ─────────────────────────────────────────────────────
# Gauge'lar anlık değeri gösterir

# Internal queue'nun anlık boyutu - backpressure'ı izlemek için kritik
queue_size = Gauge(
    name="cdc_queue_size",
    documentation="asyncio.Queue'daki anlık mesaj sayısı",
)

# Consumer'ın en son işlediği mesajın zamanı (Unix timestamp)
last_message_timestamp = Gauge(
    name="cdc_last_message_timestamp_seconds",
    documentation="En son işlenen mesajın Unix timestamp'i",
)

# Consumer'ın aktif olup olmadığı
consumer_running = Gauge(
    name="cdc_consumer_running",
    documentation="1=consumer çalışıyor, 0=durdu",
)


# ─── Histogram Metrikleri ─────────────────────────────────────────────────
# Histogram'lar dağılımı gösterir (percentile hesaplamak için kullanılır)

# Bir mesajı işleme süresi - yavaş mesajları tespit etmek için
message_processing_duration = Histogram(
    name="cdc_message_processing_duration_seconds",
    documentation="Bir mesajın işlenme süresi (saniye)",
    # bucket'lar: 1ms, 5ms, 10ms, 25ms, 50ms, 100ms, 250ms, 500ms, 1s, 2.5s, 5s
    buckets=[0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0],
)

# Elasticsearch'e batch yazma süresi
elasticsearch_batch_duration = Histogram(
    name="cdc_elasticsearch_batch_duration_seconds",
    documentation="Elasticsearch batch yazma süresi (saniye)",
    buckets=[0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0],
)
