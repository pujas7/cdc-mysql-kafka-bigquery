"""
register_connector.py
Registers the Debezium MySQL source connector via Kafka Connect REST API.
Run after docker-compose up.
"""

import requests
import json
import time
import random
import mysql.connector
from datetime import datetime

CONNECT_URL = "http://localhost:8083/connectors"

CONNECTOR_CONFIG = {
    "name": "mysql-cdc-connector",
    "config": {
        "connector.class": "io.debezium.connector.mysql.MySqlConnector",
        "tasks.max": "1",
        "database.hostname": "mysql",
        "database.port": "3306",
        "database.user": "debezium",
        "database.password": "dbzpass",
        "database.server.id": "184054",
        "topic.prefix": "seller_catalog",
        "database.include.list": "seller_catalog",
        "table.include.list": "seller_catalog.listings,seller_catalog.sellers",
        "schema.history.internal.kafka.bootstrap.servers": "kafka:9092",
        "schema.history.internal.kafka.topic": "schema-changes.seller_catalog",
        "include.schema.changes": "true",
        "snapshot.mode": "initial",
    }
}


def register_connector():
    resp = requests.post(
        CONNECT_URL,
        headers={"Content-Type": "application/json"},
        data=json.dumps(CONNECTOR_CONFIG)
    )
    if resp.status_code in (200, 201):
        print("✅ Connector registered successfully")
    elif resp.status_code == 409:
        print("ℹ️  Connector already exists")
    else:
        print(f"❌ Failed: {resp.status_code} — {resp.text}")


def simulate_seller_updates():
    """
    Simulate realistic seller activity:
    - Price changes (most common)
    - Stock updates
    - New listings
    - Status changes
    This triggers CDC events in MySQL that flow through to Kafka.
    """
    conn = mysql.connector.connect(
        host="localhost", port=3306,
        user="debezium", password="dbzpass",
        database="seller_catalog"
    )
    cursor = conn.cursor()
    print("Starting seller activity simulation... (Ctrl+C to stop)")

    listing_ids = ["L001", "L002", "L003", "L004", "L005", "L006"]
    count = 0

    try:
        while True:
            action = random.choices(
                ["price_change", "stock_update", "status_change", "new_listing"],
                weights=[0.50, 0.30, 0.15, 0.05]
            )[0]

            if action == "price_change":
                lid = random.choice(listing_ids)
                new_price = round(random.uniform(15.0, 200.0), 2)
                cursor.execute(
                    "UPDATE listings SET price = %s WHERE listing_id = %s",
                    (new_price, lid)
                )
                print(f"  💰 Price update: {lid} → ${new_price}")

            elif action == "stock_update":
                lid = random.choice(listing_ids)
                new_stock = random.randint(0, 200)
                cursor.execute(
                    "UPDATE listings SET stock_quantity = %s WHERE listing_id = %s",
                    (new_stock, lid)
                )
                print(f"  📦 Stock update: {lid} → {new_stock} units")

            elif action == "status_change":
                lid = random.choice(listing_ids)
                new_status = random.choice(["active", "inactive", "sold_out"])
                cursor.execute(
                    "UPDATE listings SET status = %s WHERE listing_id = %s",
                    (new_status, lid)
                )
                print(f"  🔄 Status change: {lid} → {new_status}")

            elif action == "new_listing":
                new_id = f"L{random.randint(100, 999)}"
                seller = random.choice(["S001", "S002", "S003"])
                price = round(random.uniform(20.0, 150.0), 2)
                cursor.execute(
                    """INSERT INTO listings (listing_id, seller_id, title, category, price, stock_quantity)
                       VALUES (%s, %s, %s, %s, %s, %s)""",
                    (new_id, seller, f"New Item {new_id}", random.choice(["Home","Fashion","Art"]), price, 50)
                )
                listing_ids.append(new_id)
                print(f"  ✨ New listing: {new_id} by {seller} @ ${price}")

            conn.commit()
            count += 1
            time.sleep(random.uniform(0.5, 2.0))

    except KeyboardInterrupt:
        print(f"\nSimulation stopped. Total DB changes: {count}")
    finally:
        cursor.close()
        conn.close()


if __name__ == "__main__":
    register_connector()
    time.sleep(3)
    simulate_seller_updates()
