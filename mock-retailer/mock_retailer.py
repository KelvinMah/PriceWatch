"""
Mock retailer server for local development and demos.

Serves three fake stores with ~12,000 products whose prices and stock levels change
deterministically over time (a seeded random walk per SKU), so the collectors have
realistic price drops, increases, sell-outs and restocks to detect.

  northmart  JSON API   GET /northmart/api/products?page=N&size=M
  maplebuy   JSON API   GET /maplebuy/api/v2/catalog?offset=N&limit=M   (different shape)
  pixelhub   HTML       GET /pixelhub/c/<category>?page=N  (listing pages)
  all stores            GET /<store>/p/<sku>               (product page with JSON-LD)

Stdlib only. Run: python mock_retailer.py --port 8090
"""
from __future__ import annotations

import argparse
import hashlib
import os
import html
import json
import math
import random
import time
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

CATEGORIES = {
    "electronics": (["Wireless Earbuds", "4K Monitor", "Mechanical Keyboard", "Gaming Mouse", "USB-C Hub",
                     "Bluetooth Speaker", "Smartwatch", "Portable SSD", "Webcam", "Noise-Cancelling Headphones"],
                    (19, 899)),
    "kitchen": (["Electric Kettle", "Air Fryer", "Chef's Knife", "Cast Iron Skillet", "Blender",
                 "Espresso Machine", "Rice Cooker", "Stand Mixer", "Toaster Oven", "Food Processor"],
                (15, 650)),
    "home": (["Desk Lamp", "Office Chair", "Bookshelf", "Area Rug", "Throw Blanket",
              "Air Purifier", "Robot Vacuum", "Humidifier", "Wall Clock", "Storage Bins"],
             (12, 700)),
    "outdoors": (["Hiking Backpack", "Tent", "Sleeping Bag", "Trekking Poles", "Headlamp",
                  "Water Filter", "Camp Stove", "Rain Jacket", "Cooler", "Hammock"],
                 (14, 520)),
    "toys": (["Building Blocks Set", "Puzzle 1000pc", "Board Game", "RC Car", "Plush Bear",
              "Art Kit", "Drone", "Train Set", "Science Kit", "Card Game"],
             (8, 240)),
    "fitness": (["Yoga Mat", "Adjustable Dumbbells", "Resistance Bands", "Foam Roller", "Jump Rope",
                 "Kettlebell", "Pull-up Bar", "Exercise Bike", "Fitness Tracker", "Massage Gun"],
                (9, 900)),
}
BRANDS = ["Acme", "Northwind", "Contoso", "Globex", "Initech", "Umbra", "Vertex", "Lumen", "Pioneer", "Kestrel",
          "Orion", "Summit", "Harbor", "Cascade", "Aurora"]
VARIANTS = ["", " Pro", " Mini", " Max", " Lite", " 2", " Plus", " XL", " SE", " Gen 3"]

# Base URL that browsers use to open product pages (links in the dashboard point here).
PUBLIC_URL = os.environ.get("PUBLIC_URL", "http://localhost:8090").rstrip("/")

RETAILERS = {
    "northmart": {"name": "NorthMart", "count": 4_500, "seed": 11},
    "maplebuy": {"name": "MapleBuy", "count": 4_500, "seed": 22},
    "pixelhub": {"name": "PixelHub", "count": 3_000, "seed": 33},
}


@dataclass(frozen=True)
class Item:
    sku: str
    name: str
    category: str
    base_price: float
    volatility: float  # 0..1, how often it changes price


def build_catalog(retailer: str, count: int, seed: int) -> list[Item]:
    rng = random.Random(seed)
    cats = list(CATEGORIES)
    items = []
    for i in range(count):
        cat = cats[i % len(cats)]
        nouns, (lo, hi) = CATEGORIES[cat]
        name = f"{rng.choice(BRANDS)} {rng.choice(nouns)}{rng.choice(VARIANTS)}"
        # log-uniform base price so cheap items are more common than expensive ones
        base = math.exp(rng.uniform(math.log(lo), math.log(hi)))
        items.append(Item(
            sku=f"{retailer[:2].upper()}-{seed}{i:06d}",
            name=name,
            category=cat,
            base_price=round(base, 2),
            volatility=rng.uniform(0.05, 0.6),
        ))
    return items


def _unit(*parts) -> float:
    """Deterministic float in [0, 1) from the given parts."""
    h = hashlib.blake2b("|".join(map(str, parts)).encode(), digest_size=8).digest()
    return int.from_bytes(h, "big") / 2**64


def price_at(item: Item, tick: int) -> tuple[float, bool]:
    """
    Price and stock for a given time tick. A price only changes on ticks where the item "moves"
    (governed by its volatility), so prices are step functions like real retail pricing.
    """
    # walk back to the most recent tick at which the item changed
    t = tick
    while t > 0 and _unit(item.sku, "move", t) > item.volatility * 0.25:
        t -= 1
        if tick - t > 500:
            break
    r = _unit(item.sku, "level", t)
    if r < 0.12:
        mult = 0.70 + _unit(item.sku, "deep", t) * 0.10  # deep sale: 20-30% off
    elif r < 0.40:
        mult = 0.85 + _unit(item.sku, "sale", t) * 0.10  # regular sale: 5-15% off
    elif r < 0.85:
        mult = 1.0
    else:
        mult = 1.03 + _unit(item.sku, "up", t) * 0.07  # price increase
    price = round(item.base_price * mult, 2)
    # psychological pricing: x.99
    price = max(0.99, math.floor(price) + 0.99) if price > 5 else price

    # stock: occasional sell-outs that last a few ticks
    in_stock = _unit(item.sku, "oos", tick // 3) > 0.06
    return price, in_stock


class Store:
    def __init__(self, tick_seconds: int):
        self.tick_seconds = tick_seconds
        self.catalogs = {r: build_catalog(r, c["count"], c["seed"]) for r, c in RETAILERS.items()}
        self.by_sku = {r: {i.sku: i for i in items} for r, items in self.catalogs.items()}

    def tick(self) -> int:
        return int(time.time() // self.tick_seconds)


def make_handler(store: Store):
    class Handler(BaseHTTPRequestHandler):
        server_version = "MockRetailer/1.0"

        def log_message(self, fmt, *args):  # quiet
            pass

        def _send(self, status: int, body: str, ctype: str):
            data = body.encode()
            self.send_response(status)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def _json(self, obj, status=200):
            self._send(status, json.dumps(obj), "application/json")

        def do_GET(self):  # noqa: N802
            url = urlparse(self.path)
            qs = {k: v[0] for k, v in parse_qs(url.query).items()}
            parts = [p for p in url.path.split("/") if p]
            tick = store.tick()

            if parts == ["health"]:
                return self._json({"status": "ok", "tick": tick})
            if parts == ["retailers"]:
                return self._json([{"code": k, "name": v["name"], "products": v["count"]} for k, v in RETAILERS.items()])

            # Simulated flakiness so collector retries get exercised
            if _unit("flaky", self.path, tick, time.time_ns() // 10**8) < 0.01:
                return self._json({"error": "upstream timeout"}, 503)

            if parts[:3] == ["northmart", "api", "products"]:
                page, size = int(qs.get("page", 1)), min(int(qs.get("size", 100)), 500)
                items = store.catalogs["northmart"]
                chunk = items[(page - 1) * size: page * size]
                out = []
                for it in chunk:
                    price, stock = price_at(it, tick)
                    out.append({"sku": it.sku, "title": it.name, "category": it.category,
                                "price": {"amount": price, "currency": "CAD"},
                                "availability": "in_stock" if stock else "out_of_stock",
                                "link": f"{PUBLIC_URL}/northmart/p/{it.sku}"})
                return self._json({"page": page, "size": size, "total": len(items),
                                   "has_more": page * size < len(items), "products": out})

            if parts[:4] == ["maplebuy", "api", "v2", "catalog"]:
                offset, limit = int(qs.get("offset", 0)), min(int(qs.get("limit", 200)), 500)
                items = store.catalogs["maplebuy"]
                out = []
                for it in items[offset: offset + limit]:
                    price, stock = price_at(it, tick)
                    out.append({"id": it.sku, "name": it.name, "dept": it.category.upper(),
                                "priceCents": int(round(price * 100)), "qtyAvailable": 0 if not stock else 5 + int(_unit(it.sku, tick) * 40),
                                "url": f"{PUBLIC_URL}/maplebuy/p/{it.sku}"})
                nxt = offset + limit if offset + limit < len(items) else None
                return self._json({"items": out, "next_offset": nxt})

            if len(parts) >= 3 and parts[0] == "pixelhub" and parts[1] == "c":
                cat = parts[2]
                page, per = int(qs.get("page", 1)), 48
                items = [i for i in store.catalogs["pixelhub"] if i.category == cat]
                chunk = items[(page - 1) * per: page * per]
                cards = []
                for it in chunk:
                    price, stock = price_at(it, tick)
                    cards.append(
                        f'<div class="product-card" data-sku="{it.sku}">'
                        f'<a class="title" href="{PUBLIC_URL}/pixelhub/p/{it.sku}">{html.escape(it.name)}</a>'
                        f'<span class="price">${price:,.2f}</span>'
                        f'<span class="stock">{"In stock" if stock else "Sold out"}</span></div>')
                next_link = f'<a rel="next" href="/pixelhub/c/{cat}?page={page + 1}">Next</a>' if page * per < len(items) else ""
                body = (f"<!doctype html><html><head><title>PixelHub — {cat}</title></head><body>"
                        f"<h1>{cat}</h1><div class='grid'>{''.join(cards)}</div>{next_link}</body></html>")
                return self._send(200, body, "text/html; charset=utf-8")

            # Product page for every store (schema.org JSON-LD so the generic collector can read it too)
            if len(parts) == 3 and parts[0] in RETAILERS and parts[1] == "p":
                retailer = parts[0]
                it = store.by_sku[retailer].get(parts[2])
                if not it:
                    return self._send(404, "<h1>Product not found</h1>", "text/html")
                price, stock = price_at(it, tick)
                store_name = RETAILERS[retailer]["name"]
                ld = {"@context": "https://schema.org", "@type": "Product", "name": it.name, "sku": it.sku,
                      "category": it.category,
                      "offers": {"@type": "Offer", "price": f"{price:.2f}", "priceCurrency": "CAD",
                                 "availability": "https://schema.org/" + ("InStock" if stock else "OutOfStock")}}
                stock_html = ('<p style="color:#16794c">In stock</p>' if stock
                              else '<p style="color:#b42318">Sold out</p>')
                body = (f"<!doctype html><html><head><meta charset='utf-8'><title>{html.escape(it.name)} | {store_name}</title>"
                        f'<script type="application/ld+json">{json.dumps(ld)}</script></head>'
                        f"<body style='font-family:system-ui;max-width:640px;margin:40px auto'>"
                        f"<p style='color:#6b7385'>{store_name} (simulated store) / {it.category}</p>"
                        f"<h1>{html.escape(it.name)}</h1>"
                        f"<p style='font-size:28px;font-weight:600'>CAD {price:,.2f}</p>{stock_html}"
                        f"<p style='color:#6b7385'>SKU {it.sku}. Prices on this mock store change every few minutes.</p>"
                        f"</body></html>")
                return self._send(200, body, "text/html; charset=utf-8")

            return self._json({"error": "not found"}, 404)

    return Handler


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="0.0.0.0")
    ap.add_argument("--port", type=int, default=8090)
    ap.add_argument("--tick-seconds", type=int, default=300,
                    help="How often (seconds) the simulated prices can change")
    args = ap.parse_args()
    store = Store(args.tick_seconds)
    total = sum(len(c) for c in store.catalogs.values())
    print(f"Mock retailer serving {total} products on {args.host}:{args.port} (tick={args.tick_seconds}s)", flush=True)
    ThreadingHTTPServer((args.host, args.port), make_handler(store)).serve_forever()


if __name__ == "__main__":
    main()