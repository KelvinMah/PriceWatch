.PHONY: up down logs backfill analytics bench test test-api test-collector it

up:            ## build and start the full stack
	docker compose up -d --build

down:
	docker compose down

logs:
	docker compose logs -f api collector

backfill:      ## publish 1M historical price records through Kafka
	docker compose --profile backfill run --rm backfill

analytics:     ## run the Spark analytics job once
	docker compose --profile analytics run --rm analytics

bench:         ## composite-index benchmark (needs: pip install mysql-connector-python)
	python3 benchmarks/index_benchmark.py --host 127.0.0.1 --iterations 1000

test: test-collector test-api

test-collector:
	cd collector && python3 -m unittest discover -s tests -t .

test-api:      ## unit tests
	cd api && mvn -q test

it:            ## integration tests (Testcontainers; needs Docker)
	cd api && mvn -q verify
