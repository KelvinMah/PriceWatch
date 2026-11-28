import json
import unittest
import urllib.error
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from pricewatch_collector.backfill import history_for
from pricewatch_collector.http import HttpClient, HttpError
from pricewatch_collector.models import Observation
from pricewatch_collector.publisher import MemoryPublisher
from pricewatch_collector.retailers.base import Collector
from pricewatch_collector.retailers.jsonld import extract_product
from pricewatch_collector.retailers.pixelhub import _ListingParser, parse_price
from pricewatch_collector.runner import Runner
from pricewatch_collector.state import ChangeTracker

T0 = datetime(2026, 9, 1, 12, 0, tzinfo=timezone.utc)


def obs(price="10.00", stock=True, at=T0, sku="A1"):
    return Observation(retailer="shop", sku=sku, name="Thing", price=price, in_stock=stock, observed_at=at)


class ObservationTest(unittest.TestCase):
    def test_price_is_quantized(self):
        self.assertEqual(obs(price=19.999).price, Decimal("20.00"))

    def test_event_id_stable_within_bucket(self):
        a = obs(at=T0)
        b = obs(at=T0 + timedelta(seconds=30))
        self.assertEqual(a.event_id(300), b.event_id(300))

    def test_event_id_changes_with_price_stock_or_bucket(self):
        base = obs().event_id(300)
        self.assertNotEqual(base, obs(price="9.99").event_id(300))
        self.assertNotEqual(base, obs(stock=False).event_id(300))
        self.assertNotEqual(base, obs(at=T0 + timedelta(minutes=6)).event_id(300))

    def test_event_shape(self):
        e = obs().to_event(300)
        self.assertEqual(e["observedAt"], "2026-09-01T12:00:00Z")
        self.assertEqual(e["price"], 10.0)
        self.assertLessEqual(len(e["eventId"]), 64)


class ChangeTrackerTest(unittest.TestCase):
    def test_publishes_only_on_change_or_heartbeat(self):
        t = ChangeTracker(heartbeat=timedelta(hours=24))
        first = obs()
        self.assertTrue(t.should_publish(first))
        t.mark_published([first])
        self.assertFalse(t.should_publish(obs(at=T0 + timedelta(hours=1))))
        self.assertTrue(t.should_publish(obs(price="9.00", at=T0 + timedelta(hours=1))))
        self.assertTrue(t.should_publish(obs(stock=False, at=T0 + timedelta(hours=1))))
        self.assertTrue(t.should_publish(obs(at=T0 + timedelta(hours=25))))


class ParsingTest(unittest.TestCase):
    def test_parse_price(self):
        self.assertEqual(parse_price("$1,299.99"), "1299.99")
        self.assertEqual(parse_price("CAD 15"), "15")
        self.assertIsNone(parse_price("call for price"))

    def test_listing_parser(self):
        html = ('<div class="product-card" data-sku="P1"><a class="title" href="/p/P1">Lamp &amp; Shade</a>'
                '<span class="price">$12.99</span><span class="stock">Sold out</span></div>'
                '<a rel="next" href="/c/home?page=2">Next</a>')
        p = _ListingParser()
        p.feed(html)
        self.assertEqual(p.cards, [{"sku": "P1", "href": "/p/P1", "name": "Lamp & Shade",
                                    "price": "$12.99", "stock": "Sold out"}])
        self.assertEqual(p.next_href, "/c/home?page=2")

    def test_jsonld_product(self):
        ld = {"@context": "https://schema.org", "@graph": [
            {"@type": "BreadcrumbList"},
            {"@type": ["Product"], "name": "Kettle", "sku": "K-1",
             "offers": [{"@type": "Offer", "price": "39.99", "priceCurrency": "USD",
                         "availability": "https://schema.org/OutOfStock"}]}]}
        html = f'<script type="application/ld+json">{json.dumps(ld)}</script>'
        p = extract_product(html)
        self.assertEqual(p["sku"], "K-1")
        self.assertEqual(p["price"], "39.99")
        self.assertEqual(p["currency"], "USD")
        self.assertFalse(p["in_stock"])

    def test_jsonld_missing(self):
        self.assertIsNone(extract_product("<html>no data</html>"))


class FlakyClient(HttpClient):
    def __init__(self, failures, code=503):
        super().__init__(rate_per_sec=1000, max_retries=3, sleep=lambda s: None)
        self.failures = failures
        self.code = code
        self.calls = 0

    def _open(self, url):
        self.calls += 1
        if self.calls <= self.failures:
            raise urllib.error.HTTPError(url, self.code, "boom", {}, None)
        return b'{"ok": true}'


class HttpRetryTest(unittest.TestCase):
    def test_retries_transient_errors(self):
        c = FlakyClient(failures=2)
        self.assertEqual(c.get_json("http://x"), {"ok": True})
        self.assertEqual(c.calls, 3)

    def test_gives_up_after_max_retries(self):
        c = FlakyClient(failures=10)
        with self.assertRaises(HttpError):
            c.get("http://x")
        self.assertEqual(c.calls, 4)

    def test_does_not_retry_404(self):
        c = FlakyClient(failures=10, code=404)
        with self.assertRaises(HttpError):
            c.get("http://x")
        self.assertEqual(c.calls, 1)


class StaticCollector(Collector):
    code = "static"

    def __init__(self, items, fail_after=None):
        super().__init__("http://unused")
        self.items = items
        self.fail_after = fail_after

    def collect(self):
        for i, o in enumerate(self.items):
            if self.fail_after is not None and i == self.fail_after:
                raise RuntimeError("site went down")
            yield o


class RunnerTest(unittest.TestCase):
    def test_second_cycle_publishes_only_changes(self):
        items = [obs(sku=f"S{i}") for i in range(5)]
        pub, tracker = MemoryPublisher(), ChangeTracker()
        Runner([StaticCollector(items)], pub, tracker, bucket_seconds=60, batch_size=2).run_once()
        self.assertEqual(len(pub.events), 5)

        changed = items[:4] + [obs(sku="S4", price="5.00")]
        Runner([StaticCollector(changed)], pub, tracker, bucket_seconds=60).run_once()
        self.assertEqual(len(pub.events), 6)
        self.assertEqual(pub.events[-1][0], "shop:S4")

    def test_partial_failure_keeps_already_collected(self):
        items = [obs(sku=f"S{i}") for i in range(5)]
        pub = MemoryPublisher()
        stats = Runner([StaticCollector(items, fail_after=3)], pub, ChangeTracker(), bucket_seconds=60).run_once()
        self.assertEqual(stats[0].errors, 1)
        self.assertEqual(len(pub.events), 3)


class BackfillTest(unittest.TestCase):
    def test_history_ends_at_current_price_and_is_ordered(self):
        product = obs(price="49.99", at=T0)
        h = history_for(product, 80, 365, seed=1)
        self.assertEqual(len(h), 80)
        self.assertEqual(h[-1].price, Decimal("49.99"))
        self.assertTrue(h[-1].in_stock)
        self.assertEqual([o.observed_at for o in h], sorted(o.observed_at for o in h))
        self.assertTrue(all(o.observed_at < T0 for o in h))

    def test_history_is_deterministic(self):
        product = obs(at=T0)
        a = [o.event_id(1) for o in history_for(product, 30, 90, seed=7)]
        b = [o.event_id(1) for o in history_for(product, 30, 90, seed=7)]
        self.assertEqual(a, b)


if __name__ == "__main__":
    unittest.main()
