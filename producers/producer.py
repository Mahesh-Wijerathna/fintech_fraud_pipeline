"""
FinTech Fraud Detection Pipeline
=================================
Kafka Producer: Simulates credit card transactions for a digital wallet provider.

Normal transactions are generated continuously.
Fraudulent patterns are injected occasionally (~5% of events):
  - "Impossible travel": same user transacts from two different countries < 10 min apart
  - "High-value": single transaction > $5,000
"""

import json
import time
import random
import uuid
import logging
from datetime import datetime, timezone
from kafka import KafkaProducer

# ── Logging ────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("TransactionProducer")

# ── Kafka config (reads from environment via Docker) ───────────────────────
import os
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC_TRANSACTIONS = "transactions"

# ── Reference data ─────────────────────────────────────────────────────────
USER_IDS = [f"USR_{i:04d}" for i in range(1, 51)]   # 50 synthetic users

MERCHANT_CATEGORIES = [
    "groceries", "electronics", "restaurants", "travel",
    "clothing", "healthcare", "entertainment", "fuel",
    "online_retail", "utilities",
]

# Domestic locations (normal)
DOMESTIC_LOCATIONS = [
    "Colombo, LK", "Kandy, LK", "Galle, LK",
    "Jaffna, LK", "Negombo, LK",
]

# Foreign locations (used in impossible-travel injections)
FOREIGN_LOCATIONS = [
    "Dubai, AE", "London, GB", "Singapore, SG",
    "New York, US", "Sydney, AU", "Tokyo, JP",
    "Paris, FR", "Toronto, CA",
]

ALL_LOCATIONS = DOMESTIC_LOCATIONS + FOREIGN_LOCATIONS

CURRENCIES = {loc: "LKR" for loc in DOMESTIC_LOCATIONS}
CURRENCIES.update({
    "Dubai, AE": "AED", "London, GB": "GBP", "Singapore, SG": "SGD",
    "New York, US": "USD", "Sydney, AU": "AUD", "Tokyo, JP": "JPY",
    "Paris, FR": "EUR", "Toronto, CA": "CAD",
})

# ── State for impossible-travel injection ──────────────────────────────────
# Tracks the last transaction time + location per user
user_last_txn: dict[str, dict] = {}


def make_normal_transaction(user_id: str) -> dict:
    """Generate a standard low-risk transaction."""
    loc = random.choice(DOMESTIC_LOCATIONS + FOREIGN_LOCATIONS[:2])
    amount = round(random.uniform(5.0, 800.0), 2)
    return {
        "transaction_id": str(uuid.uuid4()),
        "user_id": user_id,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "merchant_category": random.choice(MERCHANT_CATEGORIES),
        "amount": amount,
        "location": loc,
        "currency": CURRENCIES[loc],
        "injected_fraud": False,
        "fraud_type": None,
    }


def make_high_value_transaction(user_id: str) -> dict:
    """Inject a suspiciously high-value transaction (> $5,000)."""
    loc = random.choice(DOMESTIC_LOCATIONS)
    amount = round(random.uniform(5_001.0, 25_000.0), 2)
    log.warning(
        "[FRAUD INJECTION] HIGH-VALUE | user=%s | amount=%.2f | loc=%s",
        user_id, amount, loc,
    )
    return {
        "transaction_id": str(uuid.uuid4()),
        "user_id": user_id,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "merchant_category": random.choice(["electronics", "travel", "online_retail"]),
        "amount": amount,
        "location": loc,
        "currency": CURRENCIES[loc],
        "injected_fraud": True,
        "fraud_type": "HIGH_VALUE",
    }


def make_impossible_travel_transaction(user_id: str) -> dict | None:
    """
    Inject an impossible-travel event:
    Set the user's last known location to a domestic city (country LK),
    then immediately send a transaction from a foreign country.
    The Spark job will detect the country change within 10 minutes.
    """
    # First, ensure there's a recent domestic transaction on record
    domestic_loc = random.choice(DOMESTIC_LOCATIONS)
    foreign_loc = random.choice(FOREIGN_LOCATIONS)

    # Seed the user's last transaction as domestic (we publish this first)
    anchor_txn = {
        "transaction_id": str(uuid.uuid4()),
        "user_id": user_id,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "merchant_category": random.choice(MERCHANT_CATEGORIES),
        "amount": round(random.uniform(10.0, 200.0), 2),
        "location": domestic_loc,
        "currency": CURRENCIES[domestic_loc],
        "injected_fraud": False,
        "fraud_type": None,
    }

    # Immediately follow with a foreign transaction (impossible travel gap ~1 s)
    foreign_txn = {
        "transaction_id": str(uuid.uuid4()),
        "user_id": user_id,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "merchant_category": random.choice(MERCHANT_CATEGORIES),
        "amount": round(random.uniform(50.0, 2_000.0), 2),
        "location": foreign_loc,
        "currency": CURRENCIES[foreign_loc],
        "injected_fraud": True,
        "fraud_type": "IMPOSSIBLE_TRAVEL",
    }
    log.warning(
        "[FRAUD INJECTION] IMPOSSIBLE TRAVEL | user=%s | %s → %s",
        user_id, domestic_loc, foreign_loc,
    )
    return anchor_txn, foreign_txn


def delivery_report(err, msg):
    if err:
        log.error("Delivery failed for key %s: %s", msg.key(), err)


def build_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
        acks="all",
        retries=5,
        linger_ms=10,
    )


def publish(producer: KafkaProducer, txn: dict):
    producer.send(
        TOPIC_TRANSACTIONS,
        key=txn["user_id"],
        value=txn,
    )
    tag = f"[{'FRAUD' if txn['injected_fraud'] else 'NORMAL':6s}]"
    log.info(
        "%s txn_id=%-36s | user=%-10s | category=%-15s | amount=%9.2f | loc=%s",
        tag,
        txn["transaction_id"],
        txn["user_id"],
        txn["merchant_category"],
        txn["amount"],
        txn["location"],
    )


def main():
    log.info("Connecting to Kafka at %s ...", KAFKA_BOOTSTRAP)
    # Retry connection until Kafka is ready
    while True:
        try:
            producer = build_producer()
            log.info("Kafka producer connected. Starting transaction stream.")
            break
        except Exception as exc:
            log.warning("Kafka not ready (%s). Retrying in 5 s...", exc)
            time.sleep(5)

    txn_count = 0
    fraud_count = 0

    try:
        while True:
            user_id = random.choice(USER_IDS)
            roll = random.random()  # [0, 1)

            if roll < 0.03:
                # ~3%: inject high-value fraud
                txn = make_high_value_transaction(user_id)
                publish(producer, txn)
                fraud_count += 1
                txn_count += 1

            elif roll < 0.06:
                # ~3%: inject impossible-travel pair
                pair = make_impossible_travel_transaction(user_id)
                if pair:
                    anchor, foreign = pair
                    publish(producer, anchor)
                    txn_count += 1
                    time.sleep(0.5)
                    publish(producer, foreign)
                    fraud_count += 1
                    txn_count += 1

            else:
                # ~94%: normal transaction
                txn = make_normal_transaction(user_id)
                publish(producer, txn)
                txn_count += 1

            # Progress summary every 50 messages
            if txn_count % 50 == 0:
                log.info(
                    "─── Progress: %d transactions sent | %d fraud injections (%.1f%%) ───",
                    txn_count, fraud_count,
                    100 * fraud_count / txn_count if txn_count else 0,
                )

            producer.flush()
            time.sleep(random.uniform(0.3, 1.2))  # simulate realistic inter-arrival

    except KeyboardInterrupt:
        log.info("Producer stopped by user. Total sent: %d", txn_count)
    finally:
        producer.flush()
        producer.close()
        log.info("Kafka producer closed cleanly.")


if __name__ == "__main__":
    main()
