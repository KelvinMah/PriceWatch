"""
PriceWatch Spark analytics job.

Reads raw price change-points from MySQL and writes three serving tables the API reads:

  product_price_stats   per product: all-time low/high (+ when), 7d/30d averages, 30d low,
                        7d-vs-30d trend, and whether the live price is at its historical low
  daily_price_summary   per product per day: min / max / avg / close, forward-filled across
                        days with no change so charts and averages are time-weighted
  category_trends       per category per day: average close price and product count

Why forward-fill: the pipeline stores change-points, not samples. A product that sat at $100
for 29 days and $50 for 1 day has two records; a naive AVG says $75, the real 30-day average
is ~$98. Expanding to one row per product-day fixes that.

Run:
  spark-submit --packages com.mysql:mysql-connector-j:8.4.0 price_analytics.py \
      --jdbc-url "jdbc:mysql://localhost:3306/pricewatch" --user pricewatch --password pricewatch
"""
from __future__ import annotations

import argparse
import logging
import os
import time

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

log = logging.getLogger("price_analytics")

TREND_THRESHOLD_PCT = 2.0
PRICE = "decimal(12,2)"


def parse_args():
    ap = argparse.ArgumentParser()
    ap.add_argument("--jdbc-url", default=os.getenv("JDBC_URL", "jdbc:mysql://localhost:3306/pricewatch"))
    ap.add_argument("--user", default=os.getenv("DB_USER", "pricewatch"))
    ap.add_argument("--password", default=os.getenv("DB_PASSWORD", "pricewatch"))
    ap.add_argument("--partitions", type=int, default=int(os.getenv("READ_PARTITIONS", "8")))
    ap.add_argument("--daily-days", type=int, default=int(os.getenv("DAILY_DAYS", "365")),
                    help="how many days of daily_price_summary / category_trends to keep")
    ap.add_argument("--every-minutes", type=int, default=int(os.getenv("EVERY_MINUTES", "0")),
                    help="if > 0, re-run on this interval instead of exiting")
    return ap.parse_args()


class Job:
    def __init__(self, spark: SparkSession, args):
        self.spark = spark
        self.args = args
        sep = "&" if "?" in args.jdbc_url else "?"
        self.url = (args.jdbc_url + sep +
                    "useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC&rewriteBatchedStatements=true")
        self.props = {"user": args.user, "password": args.password, "driver": "com.mysql.cj.jdbc.Driver",
                      "fetchsize": "10000"}

    # ---------- IO ----------
    def read_table(self, query: str) -> DataFrame:
        return self.spark.read.jdbc(self.url, f"({query}) t", properties=self.props)

    def read_records(self) -> DataFrame:
        bounds = self.read_table("SELECT MIN(product_id) lo, MAX(product_id) hi FROM price_records").first()
        if bounds is None or bounds["lo"] is None:
            return None
        # Parallel read: Spark issues one range query per partition on product_id,
        # each served by the (product_id, observed_at) composite index.
        return self.spark.read.jdbc(
            self.url, "price_records", column="product_id",
            lowerBound=int(bounds["lo"]), upperBound=int(bounds["hi"]) + 1,
            numPartitions=self.args.partitions, properties=self.props,
        ).select("product_id", F.col("price").cast("double").alias("price"), "in_stock", "observed_at")

    def write(self, df: DataFrame, table: str):
        t0 = time.time()
        (df.write.mode("overwrite")
           .option("truncate", "true")  # keep the Flyway-created DDL and indexes
           .option("batchsize", "5000")
           .jdbc(self.url, table, properties=self.props))
        log.info("wrote %s in %.1fs", table, time.time() - t0)

    # ---------- transforms ----------
    @staticmethod
    def daily(records: DataFrame) -> DataFrame:
        """One row per product per day that had observations: min/max/avg and the last (close) price."""
        r = records.withColumn("day", F.to_date("observed_at"))
        last_in_day = Window.partitionBy("product_id", "day").orderBy(F.col("observed_at").desc())
        close = (r.withColumn("rn", F.row_number().over(last_in_day)).filter("rn = 1")
                 .select("product_id", "day", F.col("price").alias("close_price")))
        agg = r.groupBy("product_id", "day").agg(
            F.min("price").alias("min_price"), F.max("price").alias("max_price"), F.avg("price").alias("avg_price"))
        return agg.join(close, ["product_id", "day"])

    @staticmethod
    def forward_fill(daily: DataFrame) -> DataFrame:
        """Expand to every calendar day from a product's first observation to today, carrying the close forward."""
        spine = (daily.groupBy("product_id").agg(F.min("day").alias("first_day"))
                 .select("product_id", F.explode(F.sequence("first_day", F.current_date())).alias("day")))
        w = Window.partitionBy("product_id").orderBy("day").rowsBetween(Window.unboundedPreceding, 0)
        filled = (spine.join(daily, ["product_id", "day"], "left")
                  .withColumn("close_ff", F.last("close_price", ignorenulls=True).over(w)))
        return filled.select(
            "product_id", "day",
            F.coalesce("min_price", "close_ff").alias("min_price"),
            F.coalesce("max_price", "close_ff").alias("max_price"),
            F.coalesce("avg_price", "close_ff").alias("avg_price"),
            F.col("close_ff").alias("close_price"),
        ).filter(F.col("close_price").isNotNull())

    @staticmethod
    def product_stats(records: DataFrame, filled: DataFrame, products: DataFrame) -> DataFrame:
        cheapest_first = Window.partitionBy("product_id").orderBy(F.col("price").asc(), F.col("observed_at").asc())
        all_time_low = (records.withColumn("rn", F.row_number().over(cheapest_first)).filter("rn = 1")
                        .select("product_id", F.col("price").alias("all_time_low"),
                                F.col("observed_at").alias("all_time_low_at")))
        totals = records.groupBy("product_id").agg(F.count("*").alias("record_count"),
                                                   F.max("price").alias("all_time_high"))

        def window_stats(days: int, avg_name: str, min_name: str | None = None):
            cols = [F.avg("close_price").alias(avg_name)]
            if min_name:
                cols.append(F.min("min_price").alias(min_name))
            return (filled.filter(F.col("day") > F.date_sub(F.current_date(), days))
                    .groupBy("product_id").agg(*cols))

        w30 = window_stats(30, "avg_price_30d", "min_price_30d")
        w7 = window_stats(7, "avg_price_7d")

        trend = (F.col("avg_price_7d") - F.col("avg_price_30d")) / F.col("avg_price_30d") * 100
        stats = (totals.join(all_time_low, "product_id")
                 .join(w30, "product_id", "left")
                 .join(w7, "product_id", "left")
                 .join(products.select(F.col("id").alias("product_id"),
                                       F.col("current_price").cast("double").alias("current_price")),
                       "product_id", "left")
                 .withColumn("trend_pct_7d_vs_30d", F.round(trend, 2))
                 .withColumn("trend_label",
                             F.when(F.col("trend_pct_7d_vs_30d").isNull(), F.lit(None))
                              .when(F.col("trend_pct_7d_vs_30d") <= -TREND_THRESHOLD_PCT, "FALLING")
                              .when(F.col("trend_pct_7d_vs_30d") >= TREND_THRESHOLD_PCT, "RISING")
                              .otherwise("STABLE"))
                 .withColumn("is_at_historical_low",
                             F.coalesce(F.col("current_price") <= F.col("all_time_low") + F.lit(0.005), F.lit(False)))
                 .withColumn("computed_at", F.current_timestamp()))
        return stats.select(
            "product_id", "record_count",
            F.col("all_time_low").cast(PRICE).alias("all_time_low"), "all_time_low_at",
            F.col("all_time_high").cast(PRICE).alias("all_time_high"),
            F.col("avg_price_30d").cast(PRICE).alias("avg_price_30d"),
            F.col("min_price_30d").cast(PRICE).alias("min_price_30d"),
            F.col("avg_price_7d").cast(PRICE).alias("avg_price_7d"),
            F.col("trend_pct_7d_vs_30d").cast("decimal(8,2)").alias("trend_pct_7d_vs_30d"),
            "trend_label", "is_at_historical_low", "computed_at",
        )

    @staticmethod
    def category_trends(filled: DataFrame, products: DataFrame) -> DataFrame:
        cats = products.select(F.col("id").alias("product_id"), "category").filter(F.col("category").isNotNull())
        return (filled.join(cats, "product_id")
                .groupBy("category", "day")
                .agg(F.avg("close_price").cast(PRICE).alias("avg_price"),
                     F.countDistinct("product_id").cast("int").alias("product_count")))

    # ---------- run ----------
    def run(self):
        t0 = time.time()
        records = self.read_records()
        if records is None:
            log.warning("price_records is empty; nothing to do")
            return
        records = records.cache()
        products = self.read_table("SELECT id, category, current_price FROM products").cache()
        n = records.count()
        log.info("loaded %d price records for %d products", n, products.count())

        filled = self.forward_fill(self.daily(records)).cache()
        stats = self.product_stats(records, filled, products)
        recent = filled.filter(F.col("day") > F.date_sub(F.current_date(), self.args.daily_days))

        self.write(stats, "product_price_stats")
        self.write(recent.select(
            "product_id", "day",
            *[F.col(c).cast(PRICE).alias(c) for c in ("min_price", "max_price", "avg_price", "close_price")]),
            "daily_price_summary")
        self.write(self.category_trends(recent, products), "category_trends")

        for df in (records, products, filled):
            df.unpersist()
        log.info("analytics run complete in %.1fs", time.time() - t0)


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    args = parse_args()
    spark = (SparkSession.builder.appName("pricewatch-analytics")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", os.getenv("SHUFFLE_PARTITIONS", "16"))
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    job = Job(spark, args)
    try:
        while True:
            job.run()
            if args.every_minutes <= 0:
                break
            log.info("sleeping %d minutes", args.every_minutes)
            time.sleep(args.every_minutes * 60)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
