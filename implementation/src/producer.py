"""
producer.py
-----------
Streams synthetic Sparknov-like transactions into a Kafka topic.

The producer runs on the HOST machine (not inside Docker) and uses
localhost:9092 which maps to the EXTERNAL listener on the Kafka container.

Usage:
    python implementation/src/producer.py                    # default 10 eps
    python implementation/src/producer.py --eps 50 --topic transactions
"""
import argparse
import json
import random
import time
import uuid
from datetime import datetime, timezone

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable


# ---------------------------------------------------------------------------
# Synthetic transaction generator (mimics FDB sparknov schema)
# ---------------------------------------------------------------------------
MERCHANT_CATEGORIES = ["grocery", "travel", "entertainment", "retail", "dining"]
NUM_CARDS = 1_000
NUM_MERCHANTS = 800


def make_transaction() -> dict:
    """Generate one realistic-looking synthetic transaction."""
    card_id = f"card_{random.randint(1, NUM_CARDS)}"
    merchant_id = f"merchant_{random.randint(1, NUM_MERCHANTS)}"
    # Inject mild burstiness: ~5% chance of being fraud-like (high amount)
    is_fraud = 1 if random.random() < 0.05 else 0
    amount = (
        round(random.uniform(500.0, 5000.0), 2) if is_fraud
        else round(random.uniform(1.0, 300.0), 2)
    )
    return {
        "transaction_id":    str(uuid.uuid4()),
        "event_time":        datetime.now(timezone.utc).isoformat(),
        "amount":            amount,
        "card_id":           card_id,
        "merchant_id":       merchant_id,
        "merchant_category": random.choice(MERCHANT_CATEGORIES),
        "city":              "SimCity",
        "state":             "SimState",
        "zip":               "00000",
        "lat":               round(random.uniform(30.0, 45.0), 4),
        "long":              round(random.uniform(-120.0, -70.0), 4),
        "is_fraud":          is_fraud,
    }


# ---------------------------------------------------------------------------
# Kafka connection with retry
# ---------------------------------------------------------------------------
def connect_producer(broker: str, retries: int = 10, delay: float = 3.0) -> KafkaProducer:
    """Create a KafkaProducer with retry logic for container startup race."""
    for attempt in range(1, retries + 1):
        try:
            producer = KafkaProducer(
                bootstrap_servers=broker,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                # Throughput / reliability tuning
                acks="all",
                retries=3,
                batch_size=16_384,
                linger_ms=5,
                compression_type="gzip",
            )
            print(f"✓ Connected to Kafka at {broker}")
            return producer
        except NoBrokersAvailable:
            print(f"  Broker not ready (attempt {attempt}/{retries}), retrying in {delay}s…")
            time.sleep(delay)
    raise RuntimeError(f"Could not connect to Kafka broker at {broker} after {retries} attempts.")


# ---------------------------------------------------------------------------
# Main loop
# ---------------------------------------------------------------------------
def main():
    parser = argparse.ArgumentParser(description="FinGuard 360 Transaction Producer")
    parser.add_argument("--broker", default="localhost:9092", help="Kafka broker address")
    parser.add_argument("--topic",  default="transactions",  help="Kafka topic name")
    parser.add_argument("--eps",    type=int, default=10,    help="Events per second")
    parser.add_argument("--limit",  type=int, default=0,     help="Stop after N messages (0 = infinite)")
    args = parser.parse_args()

    producer = connect_producer(args.broker)
    delay = 1.0 / args.eps
    count = 0

    print(f"Producing to topic='{args.topic}' at {args.eps} eps "
          f"({'∞' if args.limit == 0 else args.limit} messages)…")
    print("  Press Ctrl+C to stop.\n")

    try:
        while True:
            txn = make_transaction()
            producer.send(args.topic, value=txn)
            count += 1

            if count % (args.eps * 5) == 0:          # log every 5 seconds worth
                print(f"  ↑ {count:,} messages sent | latest: {txn['transaction_id'][:8]}… "
                      f"amount=${txn['amount']:.2f} fraud={txn['is_fraud']}")

            if args.limit and count >= args.limit:
                print(f"\nReached limit of {args.limit} messages.")
                break

            time.sleep(delay)

    except KeyboardInterrupt:
        print("\nStopping producer (KeyboardInterrupt).")
    finally:
        producer.flush()
        producer.close()
        print(f"✓ Flushed & closed. Total messages produced: {count:,}")


if __name__ == "__main__":
    main()
