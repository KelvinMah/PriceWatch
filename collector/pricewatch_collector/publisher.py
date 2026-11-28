"""Kafka publishing. confluent-kafka is imported lazily so the rest of the package (and tests) run without it."""
from __future__ import annotations

import json
import logging
import sys
import threading
from typing import Protocol

log = logging.getLogger(__name__)


class Publisher(Protocol):
    def publish(self, key: str, event: dict) -> None: ...
    def flush(self, timeout: float = 30.0) -> int: ...
    def close(self) -> None: ...


class KafkaPublisher:
    """
    Idempotent, ordered producer:
      * enable.idempotence + acks=all — broker-side dedup of producer retries, no reordering
      * keyed by retailer:sku — per-product ordering on one partition
      * lz4 + linger for throughput on large backfills
    Delivery failures are counted and surfaced by flush(); the deterministic eventId makes
    re-running a failed batch safe.
    """

    def __init__(self, bootstrap: str, topic: str, extra: dict | None = None):
        from confluent_kafka import Producer  # lazy import

        conf = {
            "bootstrap.servers": bootstrap,
            "enable.idempotence": True,
            "acks": "all",
            "compression.type": "lz4",
            "linger.ms": 20,
            "batch.num.messages": 10_000,
            "queue.buffering.max.messages": 500_000,
            "message.send.max.retries": 10,
            "retry.backoff.ms": 250,
            "client.id": "pricewatch-collector",
        }
        conf.update(extra or {})
        self.topic = topic
        self.producer = Producer(conf)
        self.delivered = 0
        self.failed = 0
        self._lock = threading.Lock()

    def _on_delivery(self, err, msg):
        with self._lock:
            if err is not None:
                self.failed += 1
                log.error("delivery failed for key=%s: %s", msg.key(), err)
            else:
                self.delivered += 1

    def publish(self, key: str, event: dict) -> None:
        payload = json.dumps(event, separators=(",", ":")).encode()
        while True:
            try:
                self.producer.produce(self.topic, key=key.encode(), value=payload, on_delivery=self._on_delivery)
                break
            except BufferError:
                # local queue full: let the producer drain, then retry
                self.producer.poll(0.5)
        self.producer.poll(0)

    def flush(self, timeout: float = 30.0) -> int:
        remaining = self.producer.flush(timeout)
        if remaining:
            log.warning("%d messages still in flight after flush", remaining)
        return remaining

    def close(self) -> None:
        self.flush()


class StdoutPublisher:
    """--dry-run: print events as JSON lines instead of sending them."""

    def __init__(self, stream=None, quiet: bool = False):
        self.stream = stream or sys.stdout
        self.quiet = quiet
        self.delivered = 0
        self.failed = 0

    def publish(self, key: str, event: dict) -> None:
        self.delivered += 1
        if not self.quiet:
            self.stream.write(json.dumps({"key": key, **event}) + "\n")

    def flush(self, timeout: float = 30.0) -> int:
        self.stream.flush()
        return 0

    def close(self) -> None:
        self.flush()


class MemoryPublisher:
    """Test double."""

    def __init__(self):
        self.events: list[tuple[str, dict]] = []
        self.delivered = 0
        self.failed = 0

    def publish(self, key, event):
        self.events.append((key, event))
        self.delivered += 1

    def flush(self, timeout=30.0):
        return 0

    def close(self):
        pass
