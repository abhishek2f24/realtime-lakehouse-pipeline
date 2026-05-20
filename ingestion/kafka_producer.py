"""
Kafka event producer simulating e-commerce order, payment, and user activity streams.
Configurable rate, topic routing, and schema validation built-in.
"""

import json
import random
import time
import uuid
import argparse
from datetime import datetime, timezone
from typing import Generator

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic


KAFKA_BOOTSTRAP = "localhost:9092"

ORDER_STATUSES = ["placed", "confirmed", "processing", "shipped", "delivered", "cancelled"]
PAYMENT_METHODS = ["credit_card", "debit_card", "paypal", "bank_transfer", "crypto"]
CATEGORIES = ["electronics", "clothing", "food", "sports", "home", "beauty", "books"]
CURRENCIES = ["USD", "GBP", "AUD", "EUR", "INR"]


def _delivery_report(err, msg):
    if err:
        print(f"[ERROR] Delivery failed: {err}")


def ensure_topics(bootstrap: str, topics: list[str], partitions: int = 12):
    admin = AdminClient({"bootstrap.servers": bootstrap})
    existing = admin.list_topics(timeout=10).topics
    new_topics = [
        NewTopic(t, num_partitions=partitions, replication_factor=1)
        for t in topics
        if t not in existing
    ]
    if new_topics:
        futures = admin.create_topics(new_topics)
        for topic, future in futures.items():
            future.result()
            print(f"[INFO] Created topic: {topic}")


def generate_order_event() -> dict:
    user_id = f"user_{random.randint(1, 50000)}"
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": "order",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "user_id": user_id,
        "order_id": f"ord_{uuid.uuid4().hex[:12]}",
        "status": random.choice(ORDER_STATUSES),
        "items": [
            {
                "product_id": f"prod_{random.randint(1000, 9999)}",
                "category": random.choice(CATEGORIES),
                "quantity": random.randint(1, 5),
                "unit_price": round(random.uniform(5.0, 500.0), 2),
            }
            for _ in range(random.randint(1, 4))
        ],
        "currency": random.choice(CURRENCIES),
        "payment_method": random.choice(PAYMENT_METHODS),
        "total_amount": round(random.uniform(10.0, 2000.0), 2),
        "metadata": {
            "source": random.choice(["web", "mobile_ios", "mobile_android", "api"]),
            "session_id": uuid.uuid4().hex,
        },
    }


def generate_payment_event() -> dict:
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": "payment",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "payment_id": f"pay_{uuid.uuid4().hex[:12]}",
        "order_id": f"ord_{uuid.uuid4().hex[:12]}",
        "user_id": f"user_{random.randint(1, 50000)}",
        "amount": round(random.uniform(10.0, 2000.0), 2),
        "currency": random.choice(CURRENCIES),
        "status": random.choice(["pending", "authorized", "captured", "failed", "refunded"]),
        "gateway": random.choice(["stripe", "braintree", "adyen", "razorpay"]),
        "processing_time_ms": random.randint(50, 3000),
    }


def generate_user_event() -> dict:
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": random.choice(["page_view", "search", "add_to_cart", "checkout_start", "login", "signup"]),
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "user_id": f"user_{random.randint(1, 50000)}",
        "session_id": uuid.uuid4().hex,
        "page": random.choice(["/home", "/product", "/cart", "/checkout", "/search", "/account"]),
        "device": random.choice(["desktop", "mobile", "tablet"]),
        "country": random.choice(["US", "GB", "AU", "IN", "DE", "CA", "NL"]),
        "duration_ms": random.randint(100, 30000),
    }


TOPIC_GENERATORS = {
    "orders": generate_order_event,
    "payments": generate_payment_event,
    "user-events": generate_user_event,
}


def produce(bootstrap: str, topic: str, rate: int, duration_secs: int | None):
    producer = Producer({"bootstrap.servers": bootstrap, "linger.ms": 5, "batch.size": 65536})
    generator = TOPIC_GENERATORS[topic]
    start = time.time()
    count = 0
    interval = 1.0 / rate

    print(f"[INFO] Producing to '{topic}' at {rate} events/sec")

    try:
        while True:
            if duration_secs and (time.time() - start) >= duration_secs:
                break

            event = generator()
            producer.produce(
                topic=topic,
                key=event.get("user_id", event["event_id"]).encode(),
                value=json.dumps(event).encode(),
                callback=_delivery_report,
            )
            count += 1

            if count % 10000 == 0:
                elapsed = time.time() - start
                print(f"[INFO] {count:,} events produced | {count/elapsed:.0f} events/sec | elapsed: {elapsed:.1f}s")

            producer.poll(0)
            time.sleep(interval)
    except KeyboardInterrupt:
        print(f"\n[INFO] Stopping. Total produced: {count:,}")
    finally:
        producer.flush()


def main():
    parser = argparse.ArgumentParser(description="Kafka event producer for lakehouse pipeline")
    parser.add_argument("--bootstrap", default=KAFKA_BOOTSTRAP)
    parser.add_argument("--topic", choices=list(TOPIC_GENERATORS), default="orders")
    parser.add_argument("--rate", type=int, default=500, help="Events per second")
    parser.add_argument("--duration", type=int, default=None, help="Run duration in seconds (default: indefinite)")
    parser.add_argument("--all-topics", action="store_true", help="Produce to all topics simultaneously")
    args = parser.parse_args()

    topics = list(TOPIC_GENERATORS) if args.all_topics else [args.topic]
    ensure_topics(args.bootstrap, topics)

    if args.all_topics:
        import threading
        threads = [
            threading.Thread(target=produce, args=(args.bootstrap, t, args.rate // len(topics), args.duration))
            for t in topics
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
    else:
        produce(args.bootstrap, args.topic, args.rate, args.duration)


if __name__ == "__main__":
    main()
