"""
Collector-side change detection.

Retail prices are step functions: the same price is observed for days. Publishing every
observation would flood Kafka with no new information, so the tracker only lets an observation
through when price or stock changed, or when a heartbeat interval has elapsed (so downstream
can tell "unchanged" from "collector dead"). State lives in SQLite so restarts don't cause a
full re-publish.
"""
from __future__ import annotations

import sqlite3
import threading
from datetime import datetime, timedelta

from .models import Observation


class ChangeTracker:
    def __init__(self, path: str = ":memory:", heartbeat: timedelta = timedelta(hours=24)):
        self.heartbeat = heartbeat
        self._lock = threading.Lock()
        self.db = sqlite3.connect(path, check_same_thread=False)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("""
            CREATE TABLE IF NOT EXISTS last_seen (
                key TEXT PRIMARY KEY, price TEXT NOT NULL, in_stock INTEGER NOT NULL, published_at TEXT NOT NULL
            )""")
        self.db.commit()

    def should_publish(self, o: Observation) -> bool:
        with self._lock:
            row = self.db.execute("SELECT price, in_stock, published_at FROM last_seen WHERE key = ?",
                                  (o.key,)).fetchone()
        if row is None:
            return True
        price, in_stock, published_at = row
        if price != str(o.price) or bool(in_stock) != o.in_stock:
            return True
        return o.observed_at - datetime.fromisoformat(published_at) >= self.heartbeat

    def mark_published(self, observations: list[Observation]) -> None:
        """Call only after the producer has flushed, so a crash never marks unsent data as sent."""
        if not observations:
            return
        with self._lock:
            self.db.executemany(
                "INSERT INTO last_seen (key, price, in_stock, published_at) VALUES (?, ?, ?, ?) "
                "ON CONFLICT(key) DO UPDATE SET price=excluded.price, in_stock=excluded.in_stock, "
                "published_at=excluded.published_at",
                [(o.key, str(o.price), int(o.in_stock), o.observed_at.isoformat()) for o in observations])
            self.db.commit()

    def count(self) -> int:
        with self._lock:
            return self.db.execute("SELECT COUNT(*) FROM last_seen").fetchone()[0]
