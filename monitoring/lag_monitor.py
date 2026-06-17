"""
Watches consumer-group lag on the events topic. Lag is the single most useful
number for a streaming pipeline - if it's climbing, the consumer can't keep up.
Pushes the number to metrics and warns past a threshold.
"""

import argparse
import logging
import time

from kafka import KafkaConsumer, TopicPartition
from kafka.admin import KafkaAdminClient

from metrics import metrics

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
log = logging.getLogger("lag_monitor")

TOPIC = "ecommerce.events"
GROUP = "stream-consumer"

# if lag goes past this we're falling behind and someone should look
LAG_WARN_THRESHOLD = 10000


def get_lag(brokers: str) -> int:
    """Total lag across all partitions for our consumer group."""
    consumer = KafkaConsumer(
        bootstrap_servers=brokers,
        group_id=GROUP,
        enable_auto_commit=False,
    )

    partitions = consumer.partitions_for_topic(TOPIC)
    if not partitions:
        log.warning(f"topic {TOPIC} not found yet")
        consumer.close()
        return 0

    tps = [TopicPartition(TOPIC, p) for p in partitions]

    end_offsets = consumer.end_offsets(tps)
    committed = {tp: consumer.committed(tp) or 0 for tp in tps}

    total_lag = sum(end_offsets[tp] - committed[tp] for tp in tps)
    consumer.close()
    return total_lag


def run(brokers: str, interval: int):
    log.info(f"watching lag on {TOPIC} every {interval}s")

    while True:
        try:
            lag = get_lag(brokers)
            metrics.gauge("consumer.lag", lag, tags=[f"topic:{TOPIC}", f"group:{GROUP}"])

            if lag > LAG_WARN_THRESHOLD:
                log.warning(f"LAG HIGH: {lag:,} (threshold {LAG_WARN_THRESHOLD:,})")
            else:
                log.info(f"lag: {lag:,}")

        except Exception as e:
            # don't let a transient broker hiccup kill the monitor
            log.error(f"lag check failed: {e}")

        time.sleep(interval)


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--brokers", default="localhost:9092")
    p.add_argument("--interval", type=int, default=15)
    args = p.parse_args()

    run(args.brokers, args.interval)
