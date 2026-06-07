"""
cdc_pipeline.py
Reads CDC events from Kafka (emitted by Debezium MySQL connector),
applies deduplication/compaction, hydrates with seller data,
and writes to BigQuery or local Parquet.

Mirrors Etsy's Offsite Listing Feeds (OLF) architecture:
  MySQL (CDC) → Kafka → Compaction → Hydration → BigQuery
"""

import json
import logging
from collections import defaultdict
from datetime import datetime
from kafka import KafkaConsumer
import time

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

KAFKA_BROKER = "localhost:9092"
CDC_TOPIC = "seller_catalog.seller_catalog.listings"   # Debezium topic format
OUTPUT_TOPIC = "hydrated_listings"
BATCH_WINDOW_SECONDS = 10   # compact updates within this window


# ── Debezium CDC Event Parser ──────────────────────────────────────────────────

def parse_debezium_event(raw_message):
    """
    Parse a Debezium CDC event.
    Returns dict with: op (c/u/d/r), before, after, listing_id, ts_ms
    """
    try:
        payload = json.loads(raw_message.value.decode("utf-8"))
        op = payload.get("payload", {}).get("op", "r")         # c=create, u=update, d=delete, r=read
        before = payload.get("payload", {}).get("before") or {}
        after = payload.get("payload", {}).get("after") or {}
        ts_ms = payload.get("payload", {}).get("ts_ms", 0)

        listing_id = after.get("listing_id") or before.get("listing_id")
        return {"op": op, "before": before, "after": after,
                "listing_id": listing_id, "ts_ms": ts_ms}
    except Exception as e:
        logger.warning("Failed to parse CDC event: %s", e)
        return None


# ── Compaction: discard intermediate updates, keep only latest ─────────────────

class ListingCompactor:
    """
    Buffers CDC events per listing_id within a time window.
    For multiple updates to the same listing, only the latest is kept.
    Similar to Kafka log compaction but applied at application layer.
    """

    def __init__(self, window_seconds=10):
        self.buffer = {}           # listing_id -> latest event
        self.window_seconds = window_seconds
        self.window_start = time.time()

    def add_event(self, event):
        if event and event["listing_id"]:
            lid = event["listing_id"]
            # Keep latest by ts_ms
            if lid not in self.buffer or event["ts_ms"] > self.buffer[lid]["ts_ms"]:
                self.buffer[lid] = event

    def should_flush(self):
        return (time.time() - self.window_start) >= self.window_seconds

    def flush(self):
        events = list(self.buffer.values())
        self.buffer = {}
        self.window_start = time.time()
        return events


# ── Hydration: enrich listing with seller data ─────────────────────────────────

SELLER_CACHE = {
    "S001": {"shop_name": "CraftsByMaria",     "country": "US", "tier": "star"},
    "S002": {"shop_name": "VintageTreasures",  "country": "UK", "tier": "top"},
    "S003": {"shop_name": "ModernMakers",      "country": "CA", "tier": "standard"},
}


def hydrate_listing(event):
    """
    Enrich the listing CDC event with seller information.
    In production: call a hydration microservice / lookup from Redis.
    """
    if event["op"] == "d":
        # Deleted listing — send tombstone
        return {
            "listing_id": event["listing_id"],
            "op": "delete",
            "deleted_at": datetime.utcnow().isoformat(),
        }

    listing = event["after"]
    seller_id = listing.get("seller_id", "")
    seller = SELLER_CACHE.get(seller_id, {})

    return {
        "listing_id": listing.get("listing_id"),
        "seller_id": seller_id,
        "shop_name": seller.get("shop_name", "unknown"),
        "seller_country": seller.get("country", "unknown"),
        "seller_tier": seller.get("tier", "standard"),
        "title": listing.get("title"),
        "category": listing.get("category"),
        "price": listing.get("price"),
        "stock_quantity": listing.get("stock_quantity"),
        "status": listing.get("status"),
        "op": event["op"],
        "cdc_timestamp": datetime.utcfromtimestamp(event["ts_ms"] / 1000).isoformat(),
        "processed_at": datetime.utcnow().isoformat(),
    }


# ── BigQuery / Parquet Writer ──────────────────────────────────────────────────

def write_to_sink(hydrated_records, output_path="/tmp/cdc_output"):
    """
    Write hydrated records to Parquet (swap for BigQuery client in production).
    In production: google.cloud.bigquery.Client().insert_rows_json(...)
    """
    import os, pandas as pd
    os.makedirs(output_path, exist_ok=True)

    df = pd.DataFrame(hydrated_records)
    filename = f"{output_path}/listings_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}.parquet"
    df.to_parquet(filename, index=False)

    logger.info("Wrote %d records to %s", len(df), filename)
    return filename


# ── Main Pipeline ──────────────────────────────────────────────────────────────

def main():
    consumer = KafkaConsumer(
        CDC_TOPIC,
        bootstrap_servers=KAFKA_BROKER,
        group_id="cdc-pipeline-group",
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda x: x,   # raw bytes — parsed manually
    )

    compactor = ListingCompactor(window_seconds=BATCH_WINDOW_SECONDS)
    total_processed = 0

    logger.info("CDC pipeline started. Listening on topic: %s", CDC_TOPIC)

    try:
        for message in consumer:
            event = parse_debezium_event(message)
            if event:
                compactor.add_event(event)

            if compactor.should_flush():
                batch = compactor.flush()
                if batch:
                    hydrated = [hydrate_listing(e) for e in batch]
                    write_to_sink(hydrated)
                    total_processed += len(hydrated)
                    logger.info(
                        "Flushed batch: %d events (compacted from buffer). "
                        "Total processed: %d",
                        len(hydrated), total_processed
                    )

    except KeyboardInterrupt:
        logger.info("Pipeline stopped. Total records processed: %d", total_processed)
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
