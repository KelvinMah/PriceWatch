from __future__ import annotations

import re
from html.parser import HTMLParser
from typing import Iterator
from urllib.parse import urljoin

from ..models import Observation
from .base import Collector

PRICE_RE = re.compile(r"[-+]?\d[\d,]*\.?\d*")


def parse_price(text: str):
    m = PRICE_RE.search(text or "")
    if not m:
        return None
    return m.group(0).replace(",", "")


class _ListingParser(HTMLParser):
    """Extracts product cards and the rel=next link from a category listing page."""

    def __init__(self):
        super().__init__()
        self.cards: list[dict] = []
        self.next_href: str | None = None
        self._card: dict | None = None
        self._field: str | None = None

    def handle_starttag(self, tag, attrs):
        a = dict(attrs)
        cls = a.get("class", "") or ""
        if tag == "div" and "product-card" in cls.split():
            self._card = {"sku": a.get("data-sku")}
        elif self._card is not None and tag == "a" and "title" in cls.split():
            self._card["href"] = a.get("href")
            self._field = "name"
        elif self._card is not None and tag == "span" and cls in ("price", "stock"):
            self._field = cls
        elif tag == "a" and a.get("rel") == "next":
            self.next_href = a.get("href")

    def handle_data(self, data):
        if self._card is not None and self._field:
            self._card[self._field] = self._card.get(self._field, "") + data

    def handle_endtag(self, tag):
        if tag in ("a", "span"):
            self._field = None
        elif tag == "div" and self._card is not None:
            self.cards.append(self._card)
            self._card = None


class PixelHubCollector(Collector):
    """HTML scraper: walks category listing pages following rel=next links."""

    code = "pixelhub"
    display_name = "PixelHub"
    DEFAULT_CATEGORIES = ("electronics", "kitchen", "home", "outdoors", "toys", "fitness")

    def collect(self) -> Iterator[Observation]:
        for cat in self.options.get("categories", self.DEFAULT_CATEGORIES):
            url = f"{self.base_url}/pixelhub/c/{cat}?page=1"
            seen_pages = 0
            while url and seen_pages < 500:
                seen_pages += 1
                parser = _ListingParser()
                parser.feed(self.http.get_text(url))
                for card in parser.cards:
                    price = parse_price(card.get("price", ""))
                    if not card.get("sku") or price is None:
                        self.log.debug("skipping malformed card on %s: %s", url, card)
                        continue
                    yield self.obs(
                        sku=card["sku"],
                        name=card.get("name", "").strip(),
                        category=cat,
                        price=price,
                        in_stock="sold out" not in card.get("stock", "").lower(),
                        url=urljoin(self.base_url + "/", card.get("href", "")),
                    )
                url = urljoin(self.base_url + "/", parser.next_href) if parser.next_href else None
