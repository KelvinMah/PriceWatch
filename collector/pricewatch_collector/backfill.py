"""
Historical backfill: publish months of price history through the same Kafka pipeline the live
collectors use, so the ingestion path (dedup, ordering, retries) is exercised at volume.

  python -m pricewatch_collector.backfill --records 1000000 --days 365
  python -m pricewatch_collector.backfill --source synthetic --products 10000 --dry-run

For each product the history is a step-function random walk (sales, price hikes, sell-outs)
that ends at the product's current live price, so backfilled history joins up with what the
live collector sees. Events for a product are emitted oldest-first under the product's Kafka
key, which keeps them ordered on one partition. Ids are deterministic for a given --seed, so
re-running a backfill is a no-op downstream.
"""
from __future__ import annotations

import argparse
import logging
import math
import random
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from .config import load_config
from .models import Observation
from .publisher import KafkaPublisher, StdoutPublisher
from .runner import build_collectors

log = logging.getLogger("backfill")

CATS = ["electronics", "kitchen", "home", "outdoors", "toys", "fitness"]


def load_live_catalog(cfg) -> list[Observation]:
    products = []
    for c in build_collectors(cfg.collectors):
        n = 0
        for o in c.collect():
            products.append(o)
            n += 1
        log.info("catalog: %d products from %s", n, c.code)
    return products


def synthetic_catalog(n: int, seed: int) -> list[Observation]:
    rng = random.Random(seed)
    now = datetime.now(timezone.utc)
    out = []
    for i in range(n):
        retailer = ["northmart", "maplebuy", "pixelhub"][i % 3]
        price = round(math.exp(rng.uniform(math.log(8), math.log(900))), 2)
        out.append(Observation(retailer=retailer, retailer_name=retailer.title(), sku=f"SYN-{i:06d}",
                               name=f"Synthetic Product {i}", category=CATS[i % len(CATS)],
                               price=price, in_stock=True, observed_at=now))
    return out


def history_for(product: Observation, n_points: int, days: int, seed: int) -> list[Observation]:
    """n_points change-points over `days`, ending at the product's current price."""
    rng = random.Random(f"{seed}|{product.key}")
    end = product.observed_at - timedelta(minutes=5)
    start = end - timedelta(days=days)
    span = (end - start).total_seconds()
    # sorted random change times; first point anchored at the start of the window
    offsets = sorted(rng.random() * span for _ in range(max(n_points - 1, 0)))
    times = [start] + [start + timedelta(seconds=s) for s in offsets]

    regular = float(product.price) * rng.uniform(1.0, 1.15)  # "list" price, usually >= today's
    points = []
    price = regular
    for i, t in enumerate(times):
        r = rng.random()
        if i == len(times) - 1:
            price = float(product.price)  # join up with today
        elif r < 0.10:
            price = regular * rng.uniform(0.65, 0.80)  # big sale
        elif r < 0.40:
            price = regular * rng.uniform(0.85, 0.97)  # small sale
        elif r < 0.85:
            price = regular  # back to regular
        else:
            regular *= rng.uniform(1.01, 1.06)  # list price creeps up (inflation)
            price = regular
        in_stock = True if i == len(times) - 1 else rng.random() > 0.05
        points.append(Observation(
            retailer=product.retailer, retailer_name=product.retailer_name, sku=product.sku, name=product.name,
            category=product.category, url=product.url, currency=product.currency,
            price=Decimal(str(round(max(price, 0.5), 2))), in_stock=in_stock, observed_at=t))
    return points


def main(argv=None):
    ap = argparse.ArgumentParser(prog="backfill")
    ap.add_argument("--config")
    ap.add_argument("--source", choices=["live", "synthetic"], default="live",
                    help="live: read today's catalog from the configured retailers; synthetic: invent products")
    ap.add_argument("--products", type=int, default=10_000, help="product count for --source synthetic")
    ap.add_argument("--records", type=int, default=1_000_000, help="total historical records to publish")
    ap.add_argument("--days", type=int, default=365)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

    cfg = load_config(args.config)
    catalog = load_live_catalog(cfg) if args.source == "live" else synthetic_catalog(args.products, args.seed)
    if not catalog:
        raise SystemExit("No products found; is the retailer reachable?")

    publisher = StdoutPublisher(quiet=True) if args.dry_run else KafkaPublisher(cfg.kafka_bootstrap, cfg.topic)
    base, extra = divmod(args.records, len(catalog))
    log.info("backfilling %d records for %d products (~%d each) over %d days",
             args.records, len(catalog), base, args.days)

    sent = 0
    t0 = time.monotonic()
    for idx, product in enumerate(catalog):
        n = base + (1 if idx < extra else 0)
        for o in history_for(product, n, args.days, args.seed):
            # bucket=1s: ids are unique per (product, price, stock, second) and stable across re-runs
            publisher.publish(o.key, o.to_event(bucket_seconds=1))
            sent += 1
        if (idx + 1) % 1000 == 0:
            rate = sent / max(time.monotonic() - t0, 1e-6)
            log.info("%d/%d products, %d records (%.0f rec/s)", idx + 1, len(catalog), sent, rate)
    publisher.flush(120)
    log.info("done: %d records published in %.1fs (failed deliveries: %d)",
             sent, time.monotonic() - t0, getattr(publisher, "failed", 0))


if __name__ == "__main__":
    main()
