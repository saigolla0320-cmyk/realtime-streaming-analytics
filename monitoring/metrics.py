"""
Thin metrics wrapper. Emits to StatsD (which the Datadog agent picks up) in
prod, or just logs to stdout if no agent is around so local runs don't error out.
"""

import logging
import os

log = logging.getLogger("metrics")


class Metrics:
    def __init__(self, namespace: str = "ecommerce_stream"):
        self.namespace = namespace
        self._client = self._connect()

    def _connect(self):
        # if datadog isn't installed / configured we just no-op and log.
        # don't want a missing agent to take down the consumer.
        try:
            from datadog import statsd
            host = os.getenv("DD_AGENT_HOST", "localhost")
            log.info(f"metrics -> statsd @ {host}")
            return statsd
        except ImportError:
            log.info("datadog not available, metrics will just be logged")
            return None

    def _name(self, metric: str) -> str:
        return f"{self.namespace}.{metric}"

    def incr(self, metric: str, value: int = 1, tags: list = None):
        if self._client:
            self._client.increment(self._name(metric), value, tags=tags)
        else:
            log.debug(f"[metric] {self._name(metric)} +{value} {tags or ''}")

    def gauge(self, metric: str, value: float, tags: list = None):
        if self._client:
            self._client.gauge(self._name(metric), value, tags=tags)
        else:
            log.debug(f"[metric] {self._name(metric)} = {value} {tags or ''}")

    def timing(self, metric: str, ms: float, tags: list = None):
        if self._client:
            self._client.timing(self._name(metric), ms, tags=tags)
        else:
            log.debug(f"[metric] {self._name(metric)} {ms}ms {tags or ''}")


# module-level singleton, import this everywhere
metrics = Metrics()
