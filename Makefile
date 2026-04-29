.PHONY: up down seed enable-cdc register-cdc run-pipeline stream-start \
        dbt-run dbt-test quality analytics test clean

## ── Local Stack ──────────────────────────────────────────────────────────────
up:
	docker compose up -d --build
	@echo "Waiting for services to be healthy..."
	@sleep 30
	@echo "Services ready:"
	@echo "  Airflow UI      → http://localhost:8080  (admin/admin)"
	@echo "  Kafka UI        → http://localhost:8090"
	@echo "  MinIO Console   → http://localhost:9001  (minioadmin/minioadmin)"
	@echo "  Schema Registry → http://localhost:8081"
	@echo "  Kafka Connect   → http://localhost:8083"

down:
	docker compose down -v

## ── Source DB Setup ──────────────────────────────────────────────────────────
seed:
	@echo "Creating schema and seeding SQL Server..."
	python scripts/seed_sqlserver.py
	@echo "Done: 5,000 customers | 8,000 accounts | 100,000 transactions | 500 merchants"

enable-cdc:
	@echo "Enabling CDC on SQL Server tables..."
	python scripts/enable_cdc.py
	@echo "CDC enabled on: customers, accounts, transactions"

## ── Debezium CDC ─────────────────────────────────────────────────────────────
register-cdc:
	@echo "Registering Debezium SQL Server connector..."
	python cdc/debezium/register_connector.py
	@echo "Connector registered — check Kafka UI for topics"

## ── Pipeline Stages ──────────────────────────────────────────────────────────
bronze-to-silver:
	python -m processing.bronze_to_silver.clean_transactions
	python -m processing.bronze_to_silver.clean_accounts

silver-to-gold:
	python -m processing.silver_to_gold.aggregate_metrics

load-warehouse:
	python -m warehouse.loaders.synapse_loader

run-pipeline:
	$(MAKE) bronze-to-silver
	$(MAKE) silver-to-gold
	python -m data_quality.validate
	$(MAKE) load-warehouse
	$(MAKE) dbt-run

## ── CDC Event Consumer ───────────────────────────────────────────────────────
stream-start:
	@echo "Starting CDC event consumer (Kafka → Delta Bronze)..."
	python -m ingestion.event_consumer

## ── dbt ──────────────────────────────────────────────────────────────────────
dbt-run:
	cd dbt && dbt run --profiles-dir .

dbt-test:
	cd dbt && dbt test --profiles-dir .

dbt-docs:
	cd dbt && dbt docs generate --profiles-dir . && dbt docs serve --profiles-dir .

## ── Data Quality ─────────────────────────────────────────────────────────────
quality:
	python -m data_quality.validate

## ── Analytics ────────────────────────────────────────────────────────────────
analytics:
	python -m analytics.reports

## ── Tests ────────────────────────────────────────────────────────────────────
test:
	pytest tests/unit/ -v --cov=. --cov-report=term-missing

## ── Cleanup ──────────────────────────────────────────────────────────────────
clean:
	find . -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null || true
	find . -name "*.pyc" -delete 2>/dev/null || true
	rm -rf spark-warehouse derby.log metastore_db .pytest_cache htmlcov coverage.xml
