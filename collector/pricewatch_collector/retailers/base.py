from __future__ import annotations

import abc
import logging
from datetime import datetime, timezone
from typing import Iterator

from ..http import HttpClient
from ..models import Observation


class Collector(abc.ABC):
    """A retailer adapter. Subclasses turn a retailer's API or HTML into Observations."""

    code: str = "base"
    display_name: str = "Base"

    def __init__(self, base_url: str, http: HttpClient | None = None, **options):
        self.base_url = base_url.rstrip("/")
        self.http = http or HttpClient()
        self.options = options
        self.log = logging.getLogger(f"collector.{self.code}")

    @abc.abstractmethod
    def collect(self) -> Iterator[Observation]:
        """Yield one Observation per product currently listed."""

    def now(self) -> datetime:
        return datetime.now(timezone.utc)

    def obs(self, **kw) -> Observation:
        kw.setdefault("retailer", self.code)
        kw.setdefault("retailer_name", self.display_name)
        kw.setdefault("observed_at", self.now())
        return Observation(**kw)
