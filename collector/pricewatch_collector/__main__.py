"""
Usage:
  python -m pricewatch_collector                 # run forever against Kafka
  python -m pricewatch_collector --once          # one scrape cycle
  python -m pricewatch_collector --once --dry-run  # print events, no Kafka
"""
from __future__ import annotations

import argparse
import logging
from datetime import timedelta

from .config import load_config
from .publisher import KafkaPublisher, StdoutPublisher
from .runner import Runner, build_collectors
from .state import ChangeTracker


def main(argv=None):
    ap = argparse.ArgumentParser(prog="pricewatch_collector")
    ap.add_argument("--config", help="JSON config file (defaults to built-in mock-retailer config)")
    ap.add_argument("--once", action="store_true", help="run a single cycle and exit")
    ap.add_argument("--dry-run", action="store_true", help="print events to stdout instead of Kafka")
    ap.add_argument("--quiet", action="store_true", help="with --dry-run, only print the summary")
    ap.add_argument("-v", "--verbose", action="store_true")
    args = ap.parse_args(argv)

    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    cfg = load_config(args.config)

    publisher = StdoutPublisher(quiet=args.quiet) if args.dry_run else KafkaPublisher(cfg.kafka_bootstrap, cfg.topic)
    tracker = ChangeTracker(":memory:" if args.dry_run else cfg.state_path,
                            heartbeat=timedelta(hours=cfg.heartbeat_hours))
    runner = Runner(build_collectors(cfg.collectors), publisher, tracker,
                    bucket_seconds=cfg.bucket_seconds, max_workers=cfg.max_workers)
    try:
        if args.once:
            stats = runner.run_once()
            total = sum(s.scraped for s in stats)
            logging.info("cycle done: %d products scraped, %d events published", total, sum(s.published for s in stats))
        else:
            runner.run_forever(cfg.interval_seconds)
    finally:
        publisher.close()


if __name__ == "__main__":
    main()
