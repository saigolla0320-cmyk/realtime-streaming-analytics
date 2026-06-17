"""
Handles events that fail to parse or validate. Bad messages go to a DLQ topic
instead of crashing the consumer or getting dropped.
"""

import json
import logging

log = logging.getLogger("dlq")

DLQ_TOPIC = "ecommerce.events.dlq"


def validate_event(raw: str) -> tuple[bool, str]:
    """Returns (ok, reason). Reason is empty if ok."""
    try:
        data = json.loads(raw)
    except json.JSONDecodeError:
        return False, "not valid json"

    required = ["event_id", "event_type", "user_id", "ts"]
    missing = [f for f in required if f not in data]
    if missing:
        return False, f"missing fields: {missing}"

    # amount should never be negative - seen this from a buggy upstream test harness
    if data.get("amount", 0) < 0:
        return False, "negative amount"

    return True, ""


def send_to_dlq(producer, raw: str, reason: str):
    payload = {"original": raw, "reason": reason}
    producer.send(DLQ_TOPIC, value=json.dumps(payload).encode())
    log.warning(f"sent to dlq: {reason}")


def drain_dlq(brokers: str = "localhost:9092"):
    """Quick helper to read what's piled up in the DLQ. Handy for debugging."""
    from kafka import KafkaConsumer

    consumer = KafkaConsumer(
        DLQ_TOPIC,
        bootstrap_servers=brokers,
        auto_offset_reset="earliest",
        consumer_timeout_ms=5000,
    )

    count = 0
    for msg in consumer:
        payload = json.loads(msg.value.decode())
        print(f"  [{payload['reason']}] {payload['original'][:80]}")
        count += 1

    print(f"\n{count} messages in DLQ")
    return count


if __name__ == "__main__":
    drain_dlq()
