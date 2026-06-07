# 🔄 CDC Pipeline: MySQL → Kafka → BigQuery

> Change Data Capture pipeline using Debezium — mirrors Etsy's real-time listing feed architecture

---

## Architecture

```
[MySQL Seller Catalog]
        │  (binlog)
        ▼
[Debezium Connector]  ──►  [Kafka: seller_catalog.listings]
                                        │
                              [CDC Pipeline (Python)]
                              ┌─────────┴──────────┐
                         [Compaction]         [Hydration]
                     (discard duplicates)  (enrich with seller)
                              └─────────┬──────────┘
                                        ▼
                              [BigQuery / Parquet]
                              (hydrated_listings table)
```

---

## Tech Stack

| Component | Tool |
|---|---|
| Source Database | MySQL 8.0 (binary log enabled) |
| CDC Connector | Debezium MySQL Connector |
| Message Broker | Apache Kafka |
| Pipeline | Python (KafkaConsumer) |
| Sink | BigQuery / Parquet |
| Infrastructure | Docker Compose |

---

## Project Structure

```
project2_cdc/
├── docker-compose.yml              # MySQL, Kafka, Zookeeper, Kafka Connect
├── sql/
│   └── init.sql                    # Schema + seed data for seller catalog
├── scripts/
│   ├── register_connector.py       # Register Debezium connector + simulate DB changes
│   └── cdc_pipeline.py             # CDC consumer: parse → compact → hydrate → write
└── README.md
```

---

## Key Concepts Demonstrated

### 1. CDC with Debezium
Every INSERT, UPDATE, DELETE in MySQL emits a structured event to Kafka with `before`/`after` state.

### 2. Update Compaction
If a seller changes price 3 times quickly, only the final price matters for ads.
The `ListingCompactor` buffers events per `listing_id` within a 10-second window and discards intermediate updates — same pattern as Etsy's OLF pipeline.

### 3. Hydration
Raw CDC events only contain the changed columns. The hydration step enriches each listing with seller metadata (shop name, country, tier) before writing to the sink.

---

## Quick Start

```bash
# 1. Start all services
docker-compose up -d

# 2. Wait ~30 seconds for MySQL and Kafka Connect to be ready, then:
pip install kafka-python mysql-connector-python requests pandas pyarrow

# 3. Register Debezium connector + start simulating seller activity
python scripts/register_connector.py

# 4. In a separate terminal, start the CDC pipeline
python scripts/cdc_pipeline.py
```

---

## Sample CDC Event (Debezium format)

```json
{
  "payload": {
    "op": "u",
    "before": { "listing_id": "L001", "price": 28.00, "status": "active" },
    "after":  { "listing_id": "L001", "price": 32.50, "status": "active" },
    "ts_ms": 1705312800000
  }
}
```

## Sample Hydrated Output

```json
{
  "listing_id": "L001",
  "seller_id": "S001",
  "shop_name": "CraftsByMaria",
  "seller_country": "US",
  "seller_tier": "star",
  "title": "Handmade Ceramic Mug",
  "category": "Home",
  "price": 32.50,
  "stock_quantity": 47,
  "status": "active",
  "op": "u",
  "cdc_timestamp": "2024-01-15T10:00:00",
  "processed_at": "2024-01-15T10:00:01"
}
```

---

## What This Demonstrates
- Binary log CDC — production pattern used at Etsy, LinkedIn, Airbnb
- Debezium connector configuration for MySQL
- Event compaction to reduce duplicate downstream processing
- Enrichment/hydration pattern for denormalizing data at pipeline layer
- Near real-time latency (sub-second from DB change to sink write)
