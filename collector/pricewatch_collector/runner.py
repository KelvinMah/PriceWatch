from __future__ import annotations

import logging
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass

from .http import HttpClient
from .publisher import Publisher
from .retailers import REGISTRY, Collector
from .state import ChangeTracker

log = logging.getLogger(__name__)


@dataclass
class RunStats:
    retailer: str
    scraped: int = 0
    published: int = 0
    unchanged: int = 0
    errors: int = 0
    seconds: float = 0.0


def build_collectors(specs: list[dict]) -> list[Collector]:
    out = []
    for spec in specs:
        spec = dict(spec)
        kind = spec.pop("type")
        cls = REGISTRY.get(kind)
        if cls is None:
            raise ValueError(f"Unknown collector type {kind!r}; known: {sorted(REGISTRY)}")
        http = HttpClient(rate_per_sec=float(spec.pop("rate_per_sec", 10)))
        base_url = spec.pop("base_url", "")
        out.append(cls(base_url, http=http, **spec))
    return out


class Runner:
    def __init__(self, collectors: list[Collector], publisher: Publisher, tracker: ChangeTracker,
                 bucket_seconds: int, max_workers: int = 3, batch_size: int = 1000):
        self.collectors = collectors
        self.publisher = publisher
        self.tracker = tracker
        self.bucket_seconds = bucket_seconds
        self.max_workers = max_workers
        self.batch_size = batch_size

    def _run_one(self, collector: Collector) -> RunStats:
        stats = RunStats(collector.code)
        start = time.monotonic()
        pending = []
        try:
            for obs in collector.collect():
                stats.scraped += 1
                if not self.tracker.should_publish(obs):
                    stats.unchanged += 1
                    continue
                self.publisher.publish(obs.key, obs.to_event(self.bucket_seconds))
                pending.append(obs)
                if len(pending) >= self.batch_size:
                    self._commit(pending)
                    stats.published += len(pending)
                    pending = []
        except Exception as e:
            stats.errors += 1
            log.exception("collector %s failed after %d products: %s", collector.code, stats.scraped, e)
        finally:
            if pending:
                self._commit(pending)
                stats.published += len(pending)
            stats.seconds = time.monotonic() - start
        return stats

    def _commit(self, observations):
        # flush first; only mark as published once Kafka has acknowledged
        if self.publisher.flush() == 0:
            self.tracker.mark_published(observations)

    def run_once(self) -> list[RunStats]:
        results = []
        with ThreadPoolExecutor(max_workers=self.max_workers) as pool:
            futures = {pool.submit(self._run_one, c): c for c in self.collectors}
            for f in as_completed(futures):
                s = f.result()
                results.append(s)
                log.info("%-10s scraped=%d published=%d unchanged=%d errors=%d in %.1fs",
                         s.retailer, s.scraped, s.published, s.unchanged, s.errors, s.seconds)
        return results

    def run_forever(self, interval_seconds: int):
        while True:
            started = time.monotonic()
            self.run_once()
            elapsed = time.monotonic() - started
            time.sleep(max(1.0, interval_seconds - elapsed))
