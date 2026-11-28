"""
Composite-index benchmark for PriceWatch's hot MySQL queries.

For each query pattern it compares the composite index from V1__init.sql against the
single-column index a naive schema would have, by forcing each plan with FORCE INDEX on the
same data. Reports p50 / p95 latency and the improvement.

  Q1 product lookup     WHERE retailer_id = ? AND external_sku = ?          (every ingested event)
     composite: uq_products_retailer_sku (retailer_id, external_sku)
     baseline : bench_products_retailer  (retailer_id)
  Q2 price history      WHERE product_id = ? AND observed_at BETWEEN ? AND ? ORDER BY observed_at DESC LIMIT 500
     composite: idx_price_records_product_time (product_id, observed_at)
     baseline : bench_price_records_product   (product_id)  -> filters + filesort
  Q3 category browse    WHERE category = ? ORDER BY current_price LIMIT 50
     composite: idx_products_category_price (category, current_price)
     baseline : bench_products_category     (category)      -> filesort

Baseline indexes are created at start and dropped at the end. Run against a loaded database
(after the backfill) for meaningful numbers:

  pip install mysql-connector-python
  python benchmarks/index_benchmark.py --host localhost --iterations 2000
"""
from __future__ import annotations

import argparse
import random
import statistics
import time

import mysql.connector

BASELINE_INDEXES = {
    "bench_products_retailer": "CREATE INDEX bench_products_retailer ON products (retailer_id)",
    "bench_price_records_product": "CREATE INDEX bench_price_records_product ON price_records (product_id)",
    "bench_products_category": "CREATE INDEX bench_products_category ON products (category)",
}


def timed(cur, sql, iterations, param_fn):
    samples = []
    for _ in range(iterations):
        p = param_fn()
        t0 = time.perf_counter()
        cur.execute(sql, p)
        cur.fetchall()
        samples.append((time.perf_counter() - t0) * 1000)
    samples.sort()
    return {
        "p50": statistics.median(samples),
        "p95": samples[int(len(samples) * 0.95) - 1],
        "mean": statistics.fmean(samples),
    }


def explain(cur, sql, params):
    cur.execute("EXPLAIN " + sql, params)
    cols = [d[0] for d in cur.description]
    row = dict(zip(cols, cur.fetchone()))
    return f"key={row.get('key')} rows={row.get('rows')} extra={row.get('Extra')}"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="localhost")
    ap.add_argument("--port", type=int, default=3306)
    ap.add_argument("--user", default="pricewatch")
    ap.add_argument("--password", default="pricewatch")
    ap.add_argument("--database", default="pricewatch")
    ap.add_argument("--iterations", type=int, default=1000)
    ap.add_argument("--keep-baseline", action="store_true", help="don't drop the baseline indexes afterwards")
    args = ap.parse_args()

    conn = mysql.connector.connect(host=args.host, port=args.port, user=args.user, password=args.password,
                                   database=args.database, autocommit=True)
    cur = conn.cursor()

    cur.execute("SELECT COUNT(*) FROM products")
    n_products = cur.fetchone()[0]
    cur.execute("SELECT COUNT(*) FROM price_records")
    n_records = cur.fetchone()[0]
    print(f"Dataset: {n_products:,} products, {n_records:,} price records\n")
    if n_products == 0:
        raise SystemExit("Empty database — run the collector/backfill first.")

    cur.execute("SELECT retailer_id, external_sku FROM products")
    keys = cur.fetchall()
    cur.execute("SELECT id FROM products")
    ids = [r[0] for r in cur.fetchall()]
    cur.execute("SELECT DISTINCT category FROM products WHERE category IS NOT NULL")
    cats = [r[0] for r in cur.fetchall()]
    cur.execute("SELECT MIN(observed_at), MAX(observed_at) FROM price_records")
    lo, hi = cur.fetchone()

    cur.execute("SELECT index_name FROM information_schema.statistics WHERE table_schema = DATABASE()")
    existing = {r[0] for r in cur.fetchall()}
    created = []
    for name, ddl in BASELINE_INDEXES.items():
        if name not in existing:
            print(f"creating baseline index {name} ...")
            cur.execute(ddl)
            created.append(name)
    cur.execute("ANALYZE TABLE products, price_records")
    cur.fetchall()

    window_start = lo + (hi - lo) / 2 if lo and hi else None
    cases = [
        ("Q1 product lookup (retailer_id, external_sku)",
         "SELECT id, current_price, in_stock FROM products FORCE INDEX ({idx}) WHERE retailer_id = %s AND external_sku = %s",
         "uq_products_retailer_sku", "bench_products_retailer",
         lambda: random.choice(keys)),
        ("Q2 price history (product_id, observed_at)",
         "SELECT price, in_stock, observed_at FROM price_records FORCE INDEX ({idx}) "
         "WHERE product_id = %s AND observed_at BETWEEN %s AND %s ORDER BY observed_at DESC LIMIT 500",
         "idx_price_records_product_time", "bench_price_records_product",
         lambda: (random.choice(ids), window_start, hi)),
        ("Q3 category browse (category, current_price)",
         "SELECT id, name, current_price FROM products FORCE INDEX ({idx}) "
         "WHERE category = %s ORDER BY current_price LIMIT 50",
         "idx_products_category_price", "bench_products_category",
         lambda: (random.choice(cats),)),
    ]

    random.seed(7)
    try:
        for title, sql, composite, baseline, params in cases:
            print(title)
            results = {}
            for label, idx in (("baseline ", baseline), ("composite", composite)):
                q = sql.format(idx=idx)
                timed(cur, q, min(50, args.iterations), params)  # warm-up
                r = timed(cur, q, args.iterations, params)
                results[label] = r
                print(f"  {label}  p50={r['p50']:.3f}ms  p95={r['p95']:.3f}ms  mean={r['mean']:.3f}ms   "
                      f"[{explain(cur, q, params())}]")
            b, c = results["baseline "]["mean"], results["composite"]["mean"]
            print(f"  -> mean latency {(1 - c / b) * 100:.1f}% lower with composite index\n")
    finally:
        if not args.keep_baseline:
            for name in created:
                table = "price_records" if "price_records" in name else "products"
                cur.execute(f"DROP INDEX {name} ON {table}")
        cur.close()
        conn.close()


if __name__ == "__main__":
    main()
