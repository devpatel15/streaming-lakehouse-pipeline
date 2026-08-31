"""Synthetic e-commerce clickstream producer.

Simulates concurrent user sessions that follow a realistic browsing funnel
(page_view -> add_to_cart -> purchase, with drop-off at each stage) and
publishes JSON events to a Kafka/Redpanda topic. A configurable fraction of
events carry an event_time that is deliberately behind produced_at, to
exercise watermarking/late-data handling in the downstream Spark job.
"""

import argparse
import json
import os
import random
import time
import uuid
from collections import defaultdict
from datetime import datetime, timedelta, timezone

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka.error import KafkaException

CART_CONVERSION_RATE = 0.40
PURCHASE_CONVERSION_RATE = 0.55

# Static catalog so downstream "top products" / category aggregations are
# stable across runs instead of reshuffling every time the producer starts.
PRODUCTS = [
    {"product_id": "P0001", "name": "Wireless Earbuds", "category": "electronics", "price": 59.99},
    {"product_id": "P0002", "name": "Bluetooth Speaker", "category": "electronics", "price": 39.99},
    {"product_id": "P0003", "name": "Phone Charger", "category": "electronics", "price": 14.99},
    {"product_id": "P0004", "name": "USB-C Hub", "category": "electronics", "price": 24.99},
    {"product_id": "P0005", "name": "Smart Watch", "category": "electronics", "price": 129.99},
    {"product_id": "P0006", "name": "Cotton T-Shirt", "category": "apparel", "price": 12.99},
    {"product_id": "P0007", "name": "Denim Jacket", "category": "apparel", "price": 64.99},
    {"product_id": "P0008", "name": "Running Shoes", "category": "apparel", "price": 74.99},
    {"product_id": "P0009", "name": "Wool Sweater", "category": "apparel", "price": 44.99},
    {"product_id": "P0010", "name": "Baseball Cap", "category": "apparel", "price": 9.99},
    {"product_id": "P0011", "name": "Ceramic Mug", "category": "home", "price": 11.99},
    {"product_id": "P0012", "name": "Throw Blanket", "category": "home", "price": 29.99},
    {"product_id": "P0013", "name": "Desk Lamp", "category": "home", "price": 22.99},
    {"product_id": "P0014", "name": "Cutting Board", "category": "home", "price": 17.99},
    {"product_id": "P0015", "name": "Candle Set", "category": "home", "price": 19.99},
    {"product_id": "P0016", "name": "Mystery Novel", "category": "books", "price": 13.99},
    {"product_id": "P0017", "name": "Cookbook", "category": "books", "price": 24.99},
    {"product_id": "P0018", "name": "Sci-Fi Anthology", "category": "books", "price": 15.99},
    {"product_id": "P0019", "name": "Face Serum", "category": "beauty", "price": 27.99},
    {"product_id": "P0020", "name": "Sunscreen SPF50", "category": "beauty", "price": 16.99},
]


def parse_args():
    p = argparse.ArgumentParser(description="Synthetic clickstream event producer")
    p.add_argument("--bootstrap-servers", default="localhost:19092")
    p.add_argument("--topic", default="clickstream-events")
    p.add_argument("--rate", type=float, default=5.0, help="target events/sec")
    p.add_argument("--concurrent-sessions", type=int, default=15)
    p.add_argument("--user-pool-size", type=int, default=500)
    p.add_argument("--late-arrival-prob", type=float, default=0.05)
    p.add_argument("--max-lateness-sec", type=float, default=120.0)
    p.add_argument("--partitions", type=int, default=3)
    p.add_argument("--seed", type=int, default=None)
    p.add_argument("--duration-sec", type=float, default=None, help="stop after N seconds (default: run until Ctrl+C)")
    return p.parse_args()


def ensure_topic(bootstrap_servers, topic, partitions, retention_ms=7 * 24 * 3600 * 1000):
    admin = AdminClient({"bootstrap.servers": bootstrap_servers})
    existing = admin.list_topics(timeout=10).topics
    if topic in existing:
        print(f"Topic '{topic}' already exists.")
        return
    new_topic = NewTopic(topic, num_partitions=partitions, replication_factor=1,
                          config={"retention.ms": str(retention_ms)})
    futures = admin.create_topics([new_topic])
    for name, fut in futures.items():
        try:
            fut.result()
            print(f"Created topic '{name}' ({partitions} partitions, {retention_ms // 86400000}d retention).")
        except KafkaException as e:
            if "TOPIC_ALREADY_EXISTS" in str(e):
                print(f"Topic '{name}' already exists.")
            else:
                raise


def build_session_events(rng):
    """Returns a list of (event_type, product, quantity) for one simulated session."""
    events = []
    viewed = rng.sample(PRODUCTS, k=rng.randint(1, min(5, len(PRODUCTS))))
    for product in viewed:
        events.append(("page_view", product, 1))

    cart_items = []
    if rng.random() < CART_CONVERSION_RATE:
        n_cart = rng.randint(1, min(3, len(viewed)))
        cart_items = rng.sample(viewed, k=n_cart)
        for product in cart_items:
            events.append(("add_to_cart", product, rng.randint(1, 3)))

    if cart_items and rng.random() < PURCHASE_CONVERSION_RATE:
        for product in cart_items:
            events.append(("purchase", product, rng.randint(1, 3)))

    return events


def make_event(event_type, product, quantity, user_id, session_id, rng, late_prob, max_lateness_sec):
    now = datetime.now(timezone.utc)
    is_late = rng.random() < late_prob
    lateness = timedelta(seconds=rng.uniform(5, max_lateness_sec)) if is_late else timedelta(0)
    event_time = now - lateness
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": event_type,
        "user_id": user_id,
        "session_id": session_id,
        "product_id": product["product_id"],
        "category": product["category"],
        "price": product["price"],
        "quantity": quantity,
        # event_time is what the Spark job's watermark should be based on.
        "event_time": event_time.isoformat(),
        # produced_at/is_late exist only for local debugging of this producer;
        # the streaming job must not read is_late as a shortcut for lateness.
        "produced_at": now.isoformat(),
        "is_late": is_late,
    }


def main():
    args = parse_args()
    rng = random.Random(args.seed)

    ensure_topic(args.bootstrap_servers, args.topic, args.partitions)

    producer = Producer({
        "bootstrap.servers": args.bootstrap_servers,
        "linger.ms": 20,
        "batch.size": 32768,
        "compression.type": "snappy",
    })

    stats = defaultdict(int)
    errors = {"count": 0}

    def delivery_report(err, _msg):
        if err is not None:
            errors["count"] += 1
            print(f"Delivery failed: {err}")

    active_sessions = []
    interval = 1.0 / args.rate
    start = time.time()
    last_report = start

    print(f"Producing to {args.topic} @ {args.bootstrap_servers}  target_rate={args.rate}/s  "
          f"concurrent_sessions={args.concurrent_sessions}  late_arrival_prob={args.late_arrival_prob}")

    try:
        while True:
            if args.duration_sec is not None and (time.time() - start) >= args.duration_sec:
                break

            while len(active_sessions) < args.concurrent_sessions:
                pending = build_session_events(rng)
                if not pending:
                    continue
                active_sessions.append({
                    "user_id": f"user_{rng.randint(1, args.user_pool_size):05d}",
                    "session_id": str(uuid.uuid4()),
                    "pending": pending,
                })

            session = rng.choice(active_sessions)
            event_type, product, quantity = session["pending"].pop(0)
            if not session["pending"]:
                active_sessions.remove(session)

            event = make_event(event_type, product, quantity, session["user_id"], session["session_id"],
                                rng, args.late_arrival_prob, args.max_lateness_sec)

            producer.produce(
                args.topic,
                key=session["user_id"].encode("utf-8"),
                value=json.dumps(event).encode("utf-8"),
                callback=delivery_report,
            )
            producer.poll(0)

            stats["total"] += 1
            stats[event_type] += 1
            if event["is_late"]:
                stats["late"] += 1

            now = time.time()
            if now - last_report >= 5:
                elapsed = now - start
                print(f"[{elapsed:7.1f}s] sent={stats['total']:6d}  rate={stats['total'] / elapsed:5.1f}/s  "
                      f"page_view={stats['page_view']}  add_to_cart={stats['add_to_cart']}  "
                      f"purchase={stats['purchase']}  late={stats['late']}")
                last_report = now

            jitter = rng.uniform(-0.3, 0.3) * interval
            time.sleep(max(0.0, interval + jitter))
    except KeyboardInterrupt:
        print("\nStopping producer...")
    finally:
        producer.flush(10)
        elapsed = time.time() - start
        summary = {
            "topic": args.topic,
            "duration_sec": round(elapsed, 1),
            "total_events": stats["total"],
            "by_event_type": {
                "page_view": stats["page_view"],
                "add_to_cart": stats["add_to_cart"],
                "purchase": stats["purchase"],
            },
            "late_events": stats["late"],
            "late_pct": round(100 * stats["late"] / stats["total"], 2) if stats["total"] else 0.0,
            "effective_events_per_sec": round(stats["total"] / elapsed, 2) if elapsed else 0.0,
            "delivery_errors": errors["count"],
        }
        summary_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "run_summary.json")
        with open(summary_path, "w") as f:
            json.dump(summary, f, indent=2)
        print(json.dumps(summary, indent=2))
        print(f"Summary written to {summary_path}")


if __name__ == "__main__":
    main()
