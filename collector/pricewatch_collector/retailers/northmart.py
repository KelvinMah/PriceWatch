from __future__ import annotations

from typing import Iterator

from ..models import Observation
from .base import Collector


class NorthMartCollector(Collector):
    """Paginated JSON API: /northmart/api/products?page=N&size=M"""

    code = "northmart"
    display_name = "NorthMart"

    def collect(self) -> Iterator[Observation]:
        size = int(self.options.get("page_size", 250))
        page = 1
        while True:
            data = self.http.get_json(f"{self.base_url}/northmart/api/products?page={page}&size={size}")
            for p in data["products"]:
                yield self.obs(
                    sku=p["sku"],
                    name=p["title"],
                    category=p.get("category"),
                    price=p["price"]["amount"],
                    currency=p["price"].get("currency", "CAD"),
                    in_stock=p.get("availability") == "in_stock",
                    url=p.get("link"),
                )
            if not data.get("has_more"):
                break
            page += 1
