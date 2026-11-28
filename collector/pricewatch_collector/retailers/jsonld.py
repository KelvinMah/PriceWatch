"""
Generic collector for any product page that publishes schema.org Product JSON-LD
(most major retailers do, for search engines). Configure it with a list of URLs.
"""
from __future__ import annotations

import json
import re
from typing import Iterator
from urllib.parse import urlparse

from ..models import Observation
from .base import Collector

LD_RE = re.compile(r'<script[^>]+type=["\']application/ld\+json["\'][^>]*>(.*?)</script>', re.S | re.I)


def _iter_nodes(obj):
    if isinstance(obj, list):
        for x in obj:
            yield from _iter_nodes(x)
    elif isinstance(obj, dict):
        yield obj
        for key in ("@graph", "itemListElement"):
            if key in obj:
                yield from _iter_nodes(obj[key])


def extract_product(html: str) -> dict | None:
    """Return {name, sku, price, currency, in_stock, category} from the first Product node, or None."""
    for block in LD_RE.findall(html):
        try:
            data = json.loads(block.strip())
        except json.JSONDecodeError:
            continue
        for node in _iter_nodes(data):
            types = node.get("@type")
            types = types if isinstance(types, list) else [types]
            if "Product" not in types:
                continue
            offers = node.get("offers") or {}
            if isinstance(offers, list):
                offers = offers[0] if offers else {}
            if offers.get("@type") == "AggregateOffer":
                price = offers.get("lowPrice") or offers.get("price")
            else:
                price = offers.get("price")
            if price is None:
                continue
            availability = str(offers.get("availability", "InStock"))
            return {
                "name": node.get("name"),
                "sku": node.get("sku") or node.get("mpn") or node.get("productID"),
                "price": str(price),
                "currency": offers.get("priceCurrency", "CAD"),
                "in_stock": not any(s in availability for s in ("OutOfStock", "SoldOut", "Discontinued")),
                "category": node.get("category") if isinstance(node.get("category"), str) else None,
            }
    return None


class JsonLdProductPageCollector(Collector):
    """options: retailer_code, retailer_name, urls=[...]"""

    code = "jsonld"
    display_name = "JSON-LD"

    def __init__(self, base_url: str = "", http=None, **options):
        super().__init__(base_url or "", http, **options)
        self.code = options.get("retailer_code", self.code)
        self.display_name = options.get("retailer_name", self.display_name)

    def collect(self) -> Iterator[Observation]:
        for url in self.options.get("urls", []):
            try:
                html = self.http.get_text(url)
            except Exception as e:  # one bad page must not stop the run
                self.log.warning("failed to fetch %s: %s", url, e)
                continue
            p = extract_product(html)
            if not p:
                self.log.warning("no Product JSON-LD on %s", url)
                continue
            sku = p["sku"] or urlparse(url).path.rstrip("/").rsplit("/", 1)[-1]
            yield self.obs(sku=str(sku), name=p["name"] or sku, price=p["price"], currency=p["currency"],
                           in_stock=p["in_stock"], category=p["category"], url=url)
