from __future__ import annotations

from decimal import Decimal
from typing import Iterator

from ..models import Observation
from .base import Collector


class MapleBuyCollector(Collector):
    """Offset-paginated JSON API with prices in cents and quantity-based stock."""

    code = "maplebuy"
    display_name = "MapleBuy"

    def collect(self) -> Iterator[Observation]:
        limit = int(self.options.get("page_size", 250))
        offset = 0
        while offset is not None:
            data = self.http.get_json(f"{self.base_url}/maplebuy/api/v2/catalog?offset={offset}&limit={limit}")
            for it in data["items"]:
                yield self.obs(
                    sku=it["id"],
                    name=it["name"],
                    category=(it.get("dept") or "").lower() or None,
                    price=Decimal(it["priceCents"]) / 100,
                    in_stock=int(it.get("qtyAvailable", 0)) > 0,
                    url=it.get("url"),
                )
            offset = data.get("next_offset")
