from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import ROUND_HALF_UP, Decimal


def _money(value) -> Decimal:
    return Decimal(str(value)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


@dataclass(frozen=True)
class Observation:
    """One scraped data point for one product at one retailer."""

    retailer: str
    sku: str
    name: str
    price: Decimal
    in_stock: bool
    observed_at: datetime
    category: str | None = None
    url: str | None = None
    currency: str = "CAD"
    retailer_name: str | None = None
    extra: dict = field(default_factory=dict, compare=False, hash=False)

    def __post_init__(self):
        object.__setattr__(self, "price", _money(self.price))
        if self.observed_at.tzinfo is None:
            object.__setattr__(self, "observed_at", self.observed_at.replace(tzinfo=timezone.utc))

    @property
    def key(self) -> str:
        """Kafka partition key: all events for a product go to one partition, preserving order."""
        return f"{self.retailer}:{self.sku}"

    def event_id(self, bucket_seconds: int) -> str:
        """
        Deterministic event id. Two observations of the same product, with the same price and
        stock state, inside the same time bucket hash to the same id, so producer retries,
        collector restarts and overlapping scrape runs are deduplicated downstream.
        """
        bucket = int(self.observed_at.timestamp()) // max(bucket_seconds, 1)
        raw = f"{self.retailer}|{self.sku}|{self.price}|{int(self.in_stock)}|{bucket}"
        return hashlib.sha256(raw.encode()).hexdigest()[:40]

    def to_event(self, bucket_seconds: int) -> dict:
        return {
            "eventId": self.event_id(bucket_seconds),
            "retailer": self.retailer,
            "retailerName": self.retailer_name or self.retailer,
            "sku": self.sku,
            "name": self.name,
            "category": self.category,
            "url": self.url,
            "currency": self.currency,
            "price": float(self.price),
            "inStock": self.in_stock,
            "observedAt": self.observed_at.astimezone(timezone.utc).isoformat().replace("+00:00", "Z"),
        }
