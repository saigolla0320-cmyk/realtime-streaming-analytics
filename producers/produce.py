"""
Fires synthetic e-commerce events into Kafka. Run this in one terminal and the
consumer in another to watch the pipeline work.
"""

import argparse
import logging
import time

from kafka import KafkaProducer

from events import make_random_event

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
log = logging.getLogger("producer")

TOPIC = "ecommerce.events"


def build_producer(brokers: str) -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=brokers,
        value_serializer=lambda v: v.encode("utf-8"),
        # without acks=all a broker restart mid-run drops events silently,
        # which made the consumer counts not add up while testing
        acks="all",
        retries=3,
        linger_ms=50,
    )


def run(brokers: str, rate: int, duration: int):
    producer = build_producer(brokers)
    log.info(f"sending ~{rate} events/sec to {TOPIC} for {duration}s")

    sent = 0
    start = time.time()
    sleep_per = 1.0 / rate

    while time.time() - start < duration:
        ev = make_random_event()
        # key by user so events for the same user land on the same partition
        producer.send(TOPIC, key=ev.user_id.encode(), value=ev.to_json())
        sent += 1

        if sent % 500 == 0:
            log.info(f"sent {sent}")

        time.sleep(sleep_per)

    producer.flush()
    log.info(f"done, sent {sent} events total")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--brokers", default="localhost:9092")
    p.add_argument("--rate", type=int, default=100, help="events per second")
    p.add_argument("--duration", type=int, default=60, help="seconds to run")
    args = p.parse_args()

    run(args.brokers, args.rate, args.duration)
