"""
StreamSense AI - Real-Time Transaction & Logistics Event Producer
Simulates production-grade data streams with intentional anomaly injection
for ML model testing and validation.
"""

import json
import random
import time
import uuid
import logging
from datetime import datetime, timezone
from typing import Generator

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("streamsense.producer")

# ── Kafka Configuration ────────────────────────────────────────────
KAFKA_CONFIG = {
    "bootstrap.servers": "localhost:9092",
    "client.id": "streamsense-transaction-producer",
    "acks": "all",
    "retries": 3,
    "linger.ms": 5,
    "batch.size": 16384,
    "compression.type": "snappy",
}

TOPICS = {
    "transactions": "streamsense.transactions.raw",
    "logistics": "streamsense.logistics.raw",
    "anomalies": "streamsense.anomalies.detected",
}

# ── Realistic Data Generators ──────────────────────────────────────
MERCHANTS = [
    "Amazon Marketplace", "FedEx Store", "Walmart Online",
    "Target Digital", "Best Buy Commerce", "Home Depot Online",
]
REGIONS = ["US-WEST", "US-EAST", "US-CENTRAL", "EU-WEST", "APAC", "LATAM"]
PAYMENT_METHODS = ["CREDIT_CARD", "DEBIT_CARD", "DIGITAL_WALLET", "ACH", "CRYPTO"]
LOGISTICS_STATUS = [
    "ORDER_PLACED", "PICKUP_SCHEDULED", "IN_TRANSIT",
    "OUT_FOR_DELIVERY", "DELIVERED", "DELIVERY_FAILED",
]
CARRIERS = ["FedEx", "UPS", "USPS", "DHL", "Amazon Logistics"]


def create_topics(admin_client: AdminClient) -> None:
    """Ensure all required Kafka topics exist."""
    topic_list = [
        NewTopic(topic, num_partitions=6, replication_factor=1)
        for topic in TOPICS.values()
    ]
    fs = admin_client.create_topics(topic_list)
    for topic, f in fs.items():
        try:
            f.result()
            logger.info(f"Topic created: {topic}")
        except Exception as e:
            if "TOPIC_ALREADY_EXISTS" not in str(e):
                logger.error(f"Failed to create topic {topic}: {e}")


def delivery_report(err, msg) -> None:
    """Kafka delivery callback for reliability tracking."""
    if err is not None:
        logger.error(f"Message delivery failed: {err}")
    else:
        logger.debug(f"Delivered to {msg.topic()} [{msg.partition()}] @ offset {msg.offset()}")


def generate_transaction(
    inject_anomaly: bool = False,
    anomaly_type: str = None,
) -> dict:
    """
    Generate a realistic financial transaction event.
    
    Anomaly types:
    - volume_spike: Unusually high transaction amount
    - volume_drop: Near-zero amount (possible fraud or error)
    - rapid_fire: Milliseconds between same-user transactions
    - geo_impossible: Transactions from impossible locations
    """
    base_amount = random.lognormvariate(4.0, 1.2)  # Realistic spending distribution
    
    event = {
        "event_id": str(uuid.uuid4()),
        "event_type": "TRANSACTION",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "ingestion_ts": int(time.time() * 1000),
        "transaction_id": f"TXN-{uuid.uuid4().hex[:12].upper()}",
        "user_id": f"USR-{random.randint(10000, 99999)}",
        "merchant_id": f"MRC-{random.randint(1000, 9999)}",
        "merchant_name": random.choice(MERCHANTS),
        "amount": round(base_amount, 2),
        "currency": "USD",
        "payment_method": random.choice(PAYMENT_METHODS),
        "region": random.choice(REGIONS),
        "device_type": random.choice(["MOBILE", "DESKTOP", "TABLET", "API"]),
        "status": random.choices(
            ["SUCCESS", "PENDING", "FAILED", "DECLINED"],
            weights=[85, 8, 4, 3],
        )[0],
        "processing_time_ms": random.randint(50, 2000),
        "is_anomaly": False,
        "anomaly_type": None,
        "schema_version": "1.0",
    }

    if inject_anomaly:
        event["is_anomaly"] = True
        if anomaly_type == "volume_spike":
            event["amount"] = round(random.uniform(50000, 200000), 2)
            event["anomaly_type"] = "VOLUME_SPIKE"
        elif anomaly_type == "volume_drop":
            event["amount"] = round(random.uniform(0.01, 0.10), 2)
            event["anomaly_type"] = "MICRO_TRANSACTION"
        elif anomaly_type == "geo_impossible":
            event["region"] = f"UNKNOWN-{random.randint(100, 999)}"
            event["anomaly_type"] = "IMPOSSIBLE_GEO"
        elif anomaly_type == "burst":
            event["processing_time_ms"] = random.randint(30000, 60000)
            event["anomaly_type"] = "PROCESSING_TIMEOUT"

    return event


def generate_logistics_event(inject_anomaly: bool = False) -> dict:
    """Generate a realistic shipment tracking event."""
    event = {
        "event_id": str(uuid.uuid4()),
        "event_type": "LOGISTICS",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "ingestion_ts": int(time.time() * 1000),
        "tracking_number": f"TRACK-{uuid.uuid4().hex[:10].upper()}",
        "shipment_id": f"SHIP-{random.randint(100000, 999999)}",
        "carrier": random.choice(CARRIERS),
        "status": random.choice(LOGISTICS_STATUS),
        "origin_zip": f"{random.randint(10000, 99999)}",
        "destination_zip": f"{random.randint(10000, 99999)}",
        "weight_lbs": round(random.uniform(0.1, 150.0), 2),
        "estimated_delivery": datetime.now(timezone.utc).isoformat(),
        "scan_location": f"FACILITY-{random.randint(100, 999)}",
        "scan_lat": round(random.uniform(25.0, 48.0), 6),
        "scan_lon": round(random.uniform(-125.0, -65.0), 6),
        "delay_minutes": random.choices(
            [0, random.randint(5, 30), random.randint(60, 480)],
            weights=[70, 25, 5],
        )[0],
        "is_anomaly": inject_anomaly,
        "anomaly_type": "DELIVERY_LOOP" if inject_anomaly else None,
        "schema_version": "1.0",
    }

    if inject_anomaly:
        # Simulate a delivery loop anomaly (same scan location repeated)
        event["scan_lat"] = 37.7749  # Fixed: stuck at San Francisco
        event["scan_lon"] = -122.4194
        event["status"] = "IN_TRANSIT"
        event["delay_minutes"] = random.randint(480, 1440)

    return event


def anomaly_injection_schedule() -> Generator[tuple, None, None]:
    """
    Returns (should_inject, anomaly_type) based on realistic anomaly patterns.
    Anomalies occur ~2% of the time with varying types.
    """
    anomaly_types = [
        "volume_spike", "volume_drop", "geo_impossible", "burst"
    ]
    while True:
        if random.random() < 0.02:  # 2% anomaly rate
            yield True, random.choice(anomaly_types)
        else:
            yield False, None


def run_producer(
    tps: int = 100,
    max_messages: int = None,
    enable_logistics: bool = True,
) -> None:
    """
    Main producer loop.
    
    Args:
        tps: Target transactions per second
        max_messages: Stop after N messages (None = run forever)
        enable_logistics: Also produce logistics events
    """
    admin = AdminClient({"bootstrap.servers": KAFKA_CONFIG["bootstrap.servers"]})
    create_topics(admin)

    producer = Producer(KAFKA_CONFIG)
    anomaly_gen = anomaly_injection_schedule()

    logger.info(f"🚀 StreamSense AI Producer started | TPS target: {tps}")
    logger.info(f"Topics: {list(TOPICS.values())}")

    message_count = 0
    start_time = time.time()

    try:
        while True:
            loop_start = time.time()

            # Generate batch
            for _ in range(tps):
                inject, anomaly_type = next(anomaly_gen)

                # Transaction event
                txn = generate_transaction(inject_anomaly=inject, anomaly_type=anomaly_type)
                producer.produce(
                    topic=TOPICS["transactions"],
                    key=txn["user_id"].encode(),
                    value=json.dumps(txn).encode(),
                    callback=delivery_report,
                )

                # Logistics event (every 10th transaction)
                if enable_logistics and message_count % 10 == 0:
                    logi = generate_logistics_event(inject_anomaly=(inject and random.random() < 0.3))
                    producer.produce(
                        topic=TOPICS["logistics"],
                        key=logi["tracking_number"].encode(),
                        value=json.dumps(logi).encode(),
                        callback=delivery_report,
                    )

                message_count += 1

                if max_messages and message_count >= max_messages:
                    logger.info(f"Reached max_messages={max_messages}. Stopping.")
                    producer.flush()
                    return

            producer.poll(0)  # Non-blocking delivery callbacks

            # Metrics logging every 10 seconds
            elapsed = time.time() - start_time
            if int(elapsed) % 10 == 0:
                actual_tps = message_count / elapsed if elapsed > 0 else 0
                logger.info(
                    f"📊 Messages produced: {message_count:,} | "
                    f"Actual TPS: {actual_tps:.1f} | "
                    f"Runtime: {elapsed:.0f}s"
                )

            # Rate limiting
            loop_elapsed = time.time() - loop_start
            sleep_time = max(0, 1.0 - loop_elapsed)
            time.sleep(sleep_time)

    except KeyboardInterrupt:
        logger.info("Producer interrupted by user.")
    finally:
        logger.info(f"Flushing {producer.__len__()} remaining messages...")
        producer.flush(timeout=10)
        logger.info(f"✅ Producer finished. Total messages: {message_count:,}")


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="StreamSense AI Kafka Producer")
    parser.add_argument("--tps", type=int, default=50, help="Transactions per second")
    parser.add_argument("--max-messages", type=int, default=None, help="Max messages to produce")
    parser.add_argument("--no-logistics", action="store_true", help="Disable logistics events")
    args = parser.parse_args()

    run_producer(
        tps=args.tps,
        max_messages=args.max_messages,
        enable_logistics=not args.no_logistics,
    )
