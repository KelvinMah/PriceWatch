# PriceWatch
 
A full-stack price tracking platform. Python collectors scrape retailers and stream price observations through Kafka into a Spring Boot service that stores history in MySQL, detects price drops and restocks, and emails users who are watching a product. A Spark job turns raw history into trends, historical lows and deal rankings that the API and dashboard serve.
 
**Stack:** Java 21, Spring Boot 3.3, Spring Kafka, MySQL 8.4 (Flyway), Apache Spark 3.5 (PySpark), Python 3.12, Docker Compose.
 
```mermaid
flowchart LR
  subgraph Collectors [Python collectors]
    N[NorthMart JSON API]
    M[MapleBuy JSON API]
    P[PixelHub HTML scraper]
    J[Generic JSON-LD pages]
  end
  B[Backfill: 1M historical records]
  Collectors -- keyed by retailer:sku --> K[(Kafka: price-events)]
  B --> K
  K --> I[Spring Boot ingestion\ndedup · retries · ordering]
  K -. poison msgs .-> DLT[(price-events.DLT)]
  I --> DB[(MySQL)]
  I -- after commit, async --> A[(Kafka: price-alerts)]
  A --> NT[Notifier] --> MAIL[Email / Mailpit]
  DB --> S[Spark analytics] --> DB
  DB --> API[REST API + dashboard]
```
 
## Quick start
 
Requires Docker (give it ~6 GB of RAM).
 
```bash
docker compose up -d --build                              # MySQL, Kafka, API, mock retailer, collector, Mailpit, Kafka UI
docker compose --profile backfill run --rm backfill       # publish 1,000,000 historical price records through Kafka
docker compose --profile analytics run --rm analytics     # Spark job; re-run whenever you want fresh stats
```
 
On macOS/Linux the same commands are wrapped in the Makefile (`make up`, `make backfill`, `make analytics`, `make bench`).
 
Wait for the backfill to finish ingesting before running analytics. `SELECT COUNT(*) FROM price_records` should reach ~1M, or the `pricewatch-ingest` consumer lag in Kafka UI should hit 0.
 
`docker compose down` stops everything and keeps your data. `docker compose down -v` also deletes the database and Kafka volumes.
 
The backfill flows through the same ingestion path as live data, so ingesting 1M records takes several minutes. The Compose file starts MySQL with relaxed flush settings (`innodb_flush_log_at_trx_commit=2`, no binlog). On Docker Desktop that makes ingestion several times faster; it's a dev-only trade-off, since production would keep full durability and batch events per transaction instead.
 
| URL | What |
|---|---|
| http://localhost:8080 | Dashboard: search, price charts, analytics, create watches |
| http://localhost:8025 | Mailpit: every alert email lands here |
| http://localhost:8085 | Kafka UI: topics, consumer lag, DLT contents |
| http://localhost:8080/actuator/metrics/pricewatch.ingest.events | Ingestion counters (applied / duplicate / out-of-order) |
 
### About the data
 
The demo runs against a bundled **mock retailer** (`mock-retailer/`): 12,000 generated products across three simulated stores. Two expose JSON APIs and one is an HTML storefront. Each store also has product pages at `http://localhost:8090/<store>/p/<sku>`. Prices and stock follow a seeded random walk that changes every 2 minutes, so the pipeline sees realistic price drops, sell-outs and restocks without scraping anyone's site. The backfill generates a year of synthetic history per product, ending at its live price.
 
Everything downstream of the collectors is real: Kafka, deduplication, retries, MySQL, alerting, email and Spark all run on that data. To track real stores, use the generic JSON-LD collector (below), which reads the schema.org product data most retailer pages publish.
 
### Try an alert
 
Open a product in the dashboard and watch it with any email. When its price drops 5% or more, or it comes back in stock, an email lands in Mailpit. To trigger one immediately, publish a lower price for a watched product:
 
```powershell
$t = (Get-Date).ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ssZ")
$json = '{"eventId":"manual-test-1","retailer":"northmart","retailerName":"NorthMart","sku":"NO-11000000","name":"Lumen Webcam XL","price":51.49,"inStock":true,"observedAt":"' + $t + '"}'
$json | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic price-events
```
 
## Repository layout
 
```
api/            Spring Boot service: Kafka consumers, alerting, REST API, dashboard (static/index.html)
  db/migration/   Flyway schema with the composite indexes
collector/      Python collectors, change tracker, Kafka producer, historical backfill
mock-retailer/  Stdlib HTTP server simulating 3 retailers (two JSON APIs + one HTML store)
spark/          PySpark analytics job
benchmarks/     Composite-index benchmark against a loaded database
```
 
## How it works
 
### Collection (Python)
 
Each retailer is a `Collector` subclass that yields `Observation`s. There are four adapters: two paginated JSON APIs with different shapes, an HTML scraper that follows `rel=next` links on listing pages, and a generic **JSON-LD** collector that extracts schema.org `Product`/`Offer` data. That last one works on most real retailer product pages. Point it at URLs in a config file:
 
```json
{"type": "jsonld", "retailer_code": "mystore", "retailer_name": "My Store",
 "urls": ["https://example.com/p/123"], "rate_per_sec": 1}
```
 
- **Politeness and resilience.** Every collector gets a token-bucket rate limiter and retries transient failures (429/5xx, timeouts) with jittered exponential backoff. One retailer failing never stops the others, because they run in parallel threads.
- **Change detection.** Retail prices are step functions, so a SQLite-backed `ChangeTracker` only publishes when price or stock changed, plus a daily heartbeat. Rows are marked published only after Kafka acknowledges the flush, so a crash can't lose data.
- **Deterministic event ids.** `sha256(retailer | sku | price | stock | time-bucket)`. Producer retries, collector restarts and overlapping runs produce the same id and collapse downstream.
- **Producer.** `confluent-kafka` with `enable.idempotence`, `acks=all` and lz4 batching. Messages are keyed by `retailer:sku`, so every event for a product lands on one partition, in order.
### Ingestion (Spring Boot + Kafka)
 
`PriceEventConsumer` (6 concurrent consumers, one per partition) parses and validates each event, then `IngestionService` applies it in a single transaction:
 
1. **Idempotency claim.** `INSERT IGNORE INTO processed_events(event_id)`. A redelivered event affects 0 rows and is skipped. A concurrent duplicate blocks on the primary-key lock until the first commits. If the transaction rolls back, the claim rolls back too, so retries still work. The result is exactly-once *effects* on at-least-once delivery.
2. **Race-free upserts.** Retailer and product rows use `INSERT … ON DUPLICATE KEY UPDATE id = LAST_INSERT_ID(id)`, so two threads seeing a brand-new product never collide.
3. **Row lock** on the product (`SELECT … FOR UPDATE`), then the price record is inserted.
4. **Out-of-order protection.** An event older than the product's `last_seen_at` is kept in history but never moves current state backwards and never fires alerts.
5. **Alert evaluation** runs in the same transaction (see below).
**Retries and dead letters.** `DefaultErrorHandler` retries transient failures (deadlocks, connection blips) with exponential backoff, 4 attempts in total. Poison messages (malformed JSON, failed validation) are marked non-retryable and go straight to `<topic>.DLT`, so one bad record never blocks a partition.
 
### Alerts
 
`AlertEvaluator` is pure logic and fully unit-tested:
 
| Alert | Fires when |
|---|---|
| `RESTOCK` | out of stock → in stock, and the watch opted in |
| `TARGET_REACHED` | the watch has a target price and the new price ≤ target |
| `PRICE_DROP` | no target, and the price fell ≥ `MIN_DROP_PERCENT` (default 5%) |
 
Price alerts are rate-limited per watch. Within a 12-hour cooldown a watch is only alerted again if the price falls *below* the last alerted price. Alert rows and cooldown state commit atomically with the price record, so retried events can't double-alert.
 
**Asynchronous delivery.** After commit, an `@Async` `@TransactionalEventListener` publishes the alert to `price-alerts` on a dedicated thread pool, keeping SMTP latency off the ingestion path. A separate consumer group sends the email and marks the alert `SENT`. A redelivered alert that's already `SENT` is skipped. `PendingAlertSweeper` re-publishes anything stuck in `PENDING`, for example if the broker was down at commit time.
 
### Analytics (Spark)
 
`spark/price_analytics.py` reads `price_records` over JDBC in parallel (partitioned on `product_id`) and writes three serving tables:
 
- **`product_price_stats`**: all-time low and when it happened, all-time high, 7d/30d averages, 30d low, the 7d-vs-30d trend (`FALLING` / `STABLE` / `RISING`), and whether the live price is at its historical low.
- **`daily_price_summary`**: per product per day min/max/avg/close.
- **`category_trends`**: average price per category per day.
History is stored as change-points, not samples, so the job **forward-fills** each product to one row per calendar day before averaging. Otherwise a product at $100 for 29 days and $50 for one day would average $75 instead of about $98.
 
### Schema and composite indexes
 
Indexes in `V1__init.sql` are designed around the actual hot queries:
 
| Index | Serves |
|---|---|
| `uq_products_retailer_sku (retailer_id, external_sku)` | product lookup on every ingested event; also the upsert's uniqueness |
| `idx_price_records_product_time (product_id, observed_at)` | history charts and Spark's partitioned reads: range scan, already ordered, no filesort |
| `idx_products_category_price (category, current_price)` | category browsing sorted by price |
| `idx_watches_product_active (product_id, active)` | alert fan-out on each price change |
 
### Benchmark results
 
`benchmarks/index_benchmark.py` runs each hot query twice on the same data: once forced onto the composite index, and once onto the single-column index a naive schema would have. It reports latency plus the `EXPLAIN` plan for both. Measured locally (Docker Desktop on Windows, MySQL 8.4) with **12,000 products and 1,025,278 price records**, 2,000 iterations per query:
 
| Query | Single-column index (p50) | Composite index (p50) | Mean latency | Plan change |
|---|---|---|---|---|
| Product lookup by `(retailer_id, external_sku)` | 4.30 ms | 0.25 ms | **−93.9%** | rows examined 3,995 → 1 |
| Category browse by `(category, current_price)` | 2.75 ms | 0.50 ms | **−81.5%** | filesort eliminated |
| Price history by `(product_id, observed_at)` | 0.57 ms | 0.55 ms | −1.8% | filesort eliminated; backward index scan |
 
The product lookup runs on every ingested event, so it's the one that matters most for throughput. Price history barely changes at this scale because each product has only ~85 change-points, so sorting them is trivial. The composite index still removes the sort, and the gap would grow with denser history.
 
Reproduce it after a backfill:
 
```bash
docker run --rm --network pricewatch_default -v "$PWD/benchmarks:/bench" python:3.12-slim \
  sh -c "pip install -q mysql-connector-python && python /bench/index_benchmark.py --host mysql --iterations 2000"
```
 
The script creates the baseline indexes, runs the comparison, then drops them again. Absolute timings depend on hardware.
 
## REST API
 
| Method | Path | Description |
|---|---|---|
| GET | `/api/products?q=&category=&retailer=&inStock=&page=&size=` | Search (paged) |
| GET | `/api/products/{id}` | Product with current price and stock |
| GET | `/api/products/lookup?retailer=&sku=` | Lookup by natural key |
| GET | `/api/products/{id}/history?from=&to=&limit=` | Raw price history (defaults to 90 days) |
| GET | `/api/products/{id}/stats` | Spark stats: lows, averages, trend |
| GET | `/api/products/{id}/daily?days=` | Daily min/max/avg/close |
| GET | `/api/retailers` | Retailers |
| POST | `/api/watches` | `{productId, email, targetPrice?, notifyRestock?}`: create or update a watch |
| GET | `/api/watches?email=` | A user's active watches |
| DELETE | `/api/watches/{id}` | Stop watching |
| GET | `/api/alerts?email=` or `?productId=` | Alert history |
| GET | `/api/analytics/overview` | Platform counts |
| GET | `/api/analytics/deals?category=&limit=` | In-stock products furthest below their 30-day average |
| GET | `/api/analytics/categories/{c}/trend?days=` | Category price trend |
 
```bash
curl -X POST localhost:8080/api/watches -H 'Content-Type: application/json' \
  -d '{"productId": 42, "email": "me@example.com", "targetPrice": 49.99}'
```
 
## Tests
 
```bash
make test-collector   # Python: event ids, change tracking, HTML/JSON-LD parsing, HTTP retries, runner, backfill
make test-api         # JUnit: alert rules (cooldown, targets, restock), event validation
make it               # Testcontainers (real MySQL + Kafka): dedup, out-of-order, alert creation
```
 
## Running pieces locally (without Docker for the app)
 
```bash
docker compose up -d mysql kafka mailpit
cd api && mvn spring-boot:run                                   # API on :8080
python3 mock-retailer/mock_retailer.py --port 8090               # mock retailer
cd collector && pip install -r requirements.txt
KAFKA_BOOTSTRAP=localhost:29092 python3 -m pricewatch_collector  # live collection
python3 -m pricewatch_collector --once --dry-run                 # print events, no Kafka
```
 
## Configuration
 
| Variable | Default | Used by |
|---|---|---|
| `DB_URL`, `DB_USER`, `DB_PASSWORD` | localhost / pricewatch | API |
| `KAFKA_BOOTSTRAP` | `localhost:9092` (API), `localhost:29092` (collector) | API, collector |
| `INGEST_CONCURRENCY` | 6 | API consumer threads |
| `MIN_DROP_PERCENT` | 5.0 | Alert threshold for watches with no target |
| `MAIL_HOST`, `MAIL_PORT`, `MAIL_ENABLED` | localhost, 1025, true | Notifier (set `MAIL_ENABLED=false` to just log alerts) |
| `MOCK_RETAILER_URL` | `http://localhost:8090` | Collector default config |
| `JDBC_URL`, `EVERY_MINUTES`, `DAILY_DAYS` | | Spark job (`EVERY_MINUTES>0` keeps it running on a loop) |
 