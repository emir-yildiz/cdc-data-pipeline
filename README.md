# 🔄 CDC Pipeline — PostgreSQL → Kafka (Avro) → Elasticsearch

A tutorial project for Change Data Capture (CDC) using Python, Kafka, and Avro.

## 🏗️ Architecture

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

## 📂 Folder Structure

```
cdc-project/
│
├── docker-compose.yml          # All services are defined here
│
├── postgres/
│   └── init.sql                # Table definitions, test data, WAL settings
│
├── debezium/
│   └── connector-config.json   # PostgreSQL → Kafka connector settings
│
├── schemas/
│   ├── product_event.avsc      # Avro schema: products CDC event
│   └── dlq_event.avsc          # Avro schema: Dead Letter Queue event
│
├── consumer/                   # 🐍 Python Kafka Consumer Service
│   ├── main.py                 # FastAPI + lifespan management
│   ├── kafka_consumer.py       # Main consumer logic (asyncio)
│   ├── avro_helper.py          # Schema Registry + Avro deserialization
│   ├── elasticsearch_writer.py # Async bulk writing
│   ├── models.py               # Pydantic validation models
│   ├── metrics.py              # Prometheus metrics
│   ├── config.py               # Environment variable configuration
│   ├── requirements.txt
│   └── Dockerfile
│
├── producer/                   # 🐍 Test Data Producer Service
│   ├── main.py                 # FastAPI + async PostgreSQL writes
│   ├── config.py
│   ├── requirements.txt
│   └── Dockerfile
│
├── monitoring/
│   ├── prometheus/
│   │   └── prometheus.yml      # Scrape configuration
│   └── grafana/
│       └── provisioning/
│           ├── datasources/    # Prometheus datasource
│           └── dashboards/     # CDC dashboard (auto-loaded)
│
└── scripts/
    ├── setup.sh                # Initial setup script
    └── test.sh                 # End-to-end test script
```

## 🔑 Key Concepts

### What is CDC (Change Data Capture)?
It means capturing every change (INSERT/UPDATE/DELETE) in a database in real time.
Debezium reads PostgreSQL's WAL (Write-Ahead Log) records and sends these changes
to Kafka as events.

### Avro vs JSON
| Feature       | JSON          | Avro           |
|---------------|---------------|----------------|
| Size          | Large (~500B) | Small (~50B)   |
| Schema        | Per message   | In Registry    |
| Type safety   | Weak          | Strong         |
| Performance   | Slow parse    | Fast binary    |

### How Schema Registry Works
```
Producer:
  1. Register schema in Registry → ID: 42
  2. Avro-encode the message
  3. Send as [0x00][42][avro_data]

Consumer:
  1. Read first 5 bytes → schema_id=42
  2. Fetch schema #42 from Registry (cache it)
  3. Avro decode → Python dict
```

### How Backpressure Works
```python
# Create a bounded queue
queue = asyncio.Queue(maxsize=100)

# _poll_loop: reads from Kafka, puts into queue
await queue.put(msg)  # WAITS HERE when queue is full

# _process_loop: gets from queue, writes to ES
msg = await queue.get()  # WAITS HERE when no messages
```

### Manual Offset Commit
```
Kafka:  [msg1] [msg2] [msg3] [msg4]
                              ↑
                         committed offset

Auto commit:   crash while processing msg3 → msg3 is lost
Manual commit: commit AFTER msg3 is processed → resume from msg3 on crash
```

## 🚀 Quick Start

```bash
# 1. Start all services
docker compose up -d

# 2. Wait for services to be ready (2-3 minutes)
bash scripts/setup.sh

# 3. Test the CDC flow
bash scripts/test.sh
```

## 🌐 Service URLs

| Service | URL | Description |
|---------|-----|-------------|
| Producer API | http://localhost:8001/docs | Swagger UI |
| Consumer API | http://localhost:8000/docs | Swagger UI |
| Grafana | http://localhost:3000 | admin/admin |
| Prometheus | http://localhost:9090 | Metrics |
| Elasticsearch | http://localhost:9200 | Data store |
| Kafka Connect | http://localhost:8083 | Debezium |
| Schema Registry | http://localhost:8081 | Avro schemas |

## 🔍 Debezium Event Example

When an UPDATE is performed in PostgreSQL, Debezium produces the following event:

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

**After ExtractNewRecordState transform (unwrapped):**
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

## 🐛 Debugging

### View logs
```bash
docker compose logs consumer -f     # Consumer logs
docker compose logs debezium -f     # Debezium logs
docker compose logs kafka -f        # Kafka logs
```

### Connector status
```bash
curl http://localhost:8083/connectors/cdc-postgres-connector/status | python3 -m json.tool
```

### View registered Avro schemas
```bash
curl http://localhost:8081/subjects
curl http://localhost:8081/subjects/cdc_db.public.products-value/versions/latest
```

### View Kafka topic messages
```bash
docker exec cdc_kafka kafka-console-consumer \
    --bootstrap-server localhost:29092 \
    --topic cdc_db.public.products \
    --from-beginning \
    --max-messages 5
```

### Check the DLQ
```bash
docker exec cdc_kafka kafka-console-consumer \
    --bootstrap-server localhost:29092 \
    --topic cdc_db.public.products.dlq \
    --from-beginning
```

### Search in Elasticsearch
```bash
# All products
curl http://localhost:9200/products/_search?pretty

# By ID
curl http://localhost:9200/products/_doc/1?pretty

# Filter by category
curl -X POST http://localhost:9200/products/_search?pretty \
    -H "Content-Type: application/json" \
    -d '{"query": {"term": {"category": "electronics"}}}'
```

## ❌ Common Errors

### 1. Debezium connector in FAILED state
```bash
# Show reason
curl http://localhost:8083/connectors/cdc-postgres-connector/status

# Solution: Restart the connector
curl -X POST http://localhost:8083/connectors/cdc-postgres-connector/restart

# Reset PostgreSQL replication slot (if needed)
docker exec cdc_postgres psql -U cdc_user -d cdc_db \
    -c "SELECT pg_drop_replication_slot('debezium_slot');"
```

### 2. Consumer cannot write to Elasticsearch
```bash
# Check ES cluster health
curl http://localhost:9200/_cluster/health?pretty

# Does the index exist?
curl http://localhost:9200/_cat/indices?v
```

### 3. Avro deserialization error
```bash
# Check Schema Registry
curl http://localhost:8081/subjects

# Find the schema_id in consumer logs
docker compose logs consumer | grep "schema_id"
```

### 4. Memory full / OOM
Reduce the queue size:
```yaml
# docker-compose.yml
environment:
  QUEUE_MAX_SIZE: "50"    # Reduce from 100 to 50
  BATCH_SIZE: "5"         # Reduce batch size
```

## 📊 Prometheus Queries (for Grafana)

```promql
# Processing rate (messages/second)
rate(cdc_messages_consumed_total[1m])

# Elasticsearch p95 write duration
histogram_quantile(0.95, rate(cdc_elasticsearch_batch_duration_seconds_bucket[5m]))

# Error rate
rate(cdc_messages_failed_total[5m])

# Queue fill percentage
cdc_queue_size / 100 * 100
```

## 🧹 Cleanup

```bash
# Stop services
docker compose down

# Also delete data
docker compose down -v
```