# Banking Lakehouse Pipeline

An end-to-end, production-grade Data Engineering pipeline for **Retail Banking Analytics**,
built with Python, Apache Spark, Delta Lake, and Microsoft Azure.

Implements real-time **Change Data Capture (CDC)** with Debezium, **Lakehouse Architecture**
(Delta Lake on ADLS Gen2), **SCD Type 2** for dimension history, and **Power BI** dashboards
for fraud monitoring, customer CLV, and AML compliance.

---

## Architecture

```
┌──────────────────────────────────────────────────────────────────────────────┐
│                         SOURCE  (SQL Server 2022)                            │
│         customers │ accounts │ transactions │ merchants                      │
│                   CDC enabled via sys.sp_cdc_enable_table                    │
└──────────────────────┬───────────────────────────────────────────────────────┘
                       │  Debezium SQL Server Connector
                       │  (reads transaction log — zero latency)
                       ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│              AZURE EVENT HUBS  (Kafka-compatible)                            │
│  banking.dbo.transactions │ banking.dbo.accounts │ banking.dbo.customers     │
│  Avro serialization via Azure Schema Registry                                │
└──────────────────────┬───────────────────────────────────────────────────────┘
                       │  Event Consumer (PySpark)
                       ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│              BRONZE LAYER  (ADLS Gen2 — Delta Lake)                          │
│  Raw CDC envelopes: before/after/op/ts_ms                                    │
│  Partitioned by ingest_date + op (c/u/d)                                     │
│  ACID transactions │ time travel │ schema evolution                          │
└──────────────────────┬───────────────────────────────────────────────────────┘
                       │  PySpark (Databricks / local)
                       ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│              SILVER LAYER  (ADLS Gen2 — Delta Lake)                          │
│  Clean, typed, validated data                                                │
│  transactions   — MERGE upsert on transaction_id                             │
│  accounts_history — SCD Type 2 (valid_from / valid_to / is_current)         │
│  customers      — Deduplicated, enriched with age/age_band                   │
└──────────────┬───────────────────────────┬───────────────────────────────────┘
               │  Data Quality Gate        │  PySpark
               ▼                           ▼
┌──────────────────────────┐  ┌────────────────────────────────────────────────┐
│   QUALITY CHECKS         │  │         GOLD LAYER  (ADLS Gen2 — Delta)        │
│   - Uniqueness           │  │  daily_transaction_summary                     │
│   - Null rates           │  │  fraud_indicators (risk scoring)               │
│   - Valid enumerations   │  │  customer_360 (CLV + churn + segmentation)     │
│   - Negative balance     │  │  aml_alerts (structuring + large deposits)     │
│   - KYC status           │  └──────────────────────┬─────────────────────────┘
└──────────────────────────┘                         │  Synapse COPY / psycopg2
                                                     ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│              WAREHOUSE  (Azure Synapse / PostgreSQL local)                   │
│  staging.*  →  dwh.* (Star Schema + SCD Type 2)  →  analytics.* (Views)    │
│  fact_transactions │ dim_customers │ dim_accounts │ dim_date                 │
└──────────────────────────────┬───────────────────────────────────────────────┘
                               │  dbt
                               ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│                    DBT TRANSFORMATIONS                                        │
│  staging/ → marts/finance/ → marts/risk/ → marts/customer/                  │
│  fct_transactions │ daily_transaction_summary                                │
│  fraud_signals    │ customer_360 │ aml_alerts                               │
└──────────────────────────────┬───────────────────────────────────────────────┘
                               │
                               ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│                    POWER BI DASHBOARDS                                        │
│  Transaction Overview │ Fraud & Risk │ Customer Analytics │ AML Compliance   │
└──────────────────────────────────────────────────────────────────────────────┘

        Orchestration: Apache Airflow 2.8        Infrastructure: Terraform (Azure)
        CI/CD: GitHub Actions                    Secrets: Azure Key Vault
        Delta VACUUM: Nightly compaction DAG     Schema: Azure Schema Registry (Avro)
```

---

## Tech Stack

| Layer | Technology |
|---|---|
| Source DB | SQL Server 2022 (Docker Developer Edition) |
| CDC | Debezium 2.4 (SQL Server connector) |
| Schema Registry | Azure Schema Registry / Confluent (Avro) |
| Streaming | Azure Event Hubs (Kafka API) |
| Data Lake | ADLS Gen2 / MinIO (local) — **Delta Lake format** |
| Processing | Apache Spark (PySpark 3.5 + delta-spark 3.0) |
| Secrets | Azure Key Vault |
| Warehouse | Azure Synapse Analytics / PostgreSQL (local) |
| Transformations | dbt-core 1.7 |
| Dashboards | **Power BI** (connected to Synapse) |
| Orchestration | Apache Airflow 2.8 |
| Infrastructure | Terraform (Azure provider) |
| CI/CD | GitHub Actions |

---

## Data Engineering Concepts Covered

- **Change Data Capture (CDC)** — Debezium reads SQL Server transaction log in real-time
- **Delta Lake / Lakehouse** — ACID transactions, time travel, schema evolution on data lake
- **SCD Type 2** — Full account history with valid_from/valid_to/is_current
- **Delta MERGE (Upsert)** — CDC updates applied efficiently to Silver tables
- **Avro + Schema Registry** — Enforced data contracts between CDC producer and Spark consumer
- **Fraud Signal Detection** — Velocity spikes, off-hours transactions, large cash, round amounts
- **AML Indicators** — Structuring detection, large deposits, rapid fund movement
- **Customer 360** — CLV, churn risk, digital adoption, segmentation
- **Star Schema** — fact_transactions + dim_customers (SCD2) + dim_accounts (SCD2) + dim_date
- **dbt** — Staging → Marts (finance/risk/customer) with referential tests
- **Power BI** — Live dashboards connected to Synapse warehouse
- **Azure Key Vault** — No hardcoded secrets anywhere
- **Terraform** — Full Azure IaC (ADLS, Synapse, Event Hubs, SQL Server, Key Vault)
- **Airflow** — Hourly CDC pipeline DAG + nightly reconciliation DAG

---

## Quick Start (Local)

### Prerequisites
- Docker & Docker Compose
- Python 3.11+
- Make
- [Power BI Desktop](https://powerbi.microsoft.com/desktop) (for dashboards)

### 1. Clone & setup
```bash
git clone https://github.com/iamkasha/banking-lakehouse-pipeline
cd banking-lakehouse-pipeline
cp .env.example .env
pip install -r requirements.txt
```

### 2. Start all services
```bash
make up
```

| Service | URL | Credentials |
|---|---|---|
| Airflow UI | http://localhost:8080 | admin / admin |
| Kafka UI | http://localhost:8090 | — |
| MinIO Console | http://localhost:9001 | minioadmin / minioadmin |
| Schema Registry | http://localhost:8081 | — |
| Kafka Connect | http://localhost:8083 | — |

### 3. Seed source data + enable CDC
```bash
make seed          # 5K customers, 8K accounts, 100K transactions, 500 merchants
make enable-cdc    # enables SQL Server CDC on all tables
```

### 4. Register Debezium connector
```bash
make register-cdc  # starts streaming changes from SQL Server → Kafka
```

### 5. Start CDC consumer (Kafka → Delta Bronze)
```bash
make stream-start  # runs event consumer writing Delta tables to MinIO
```

### 6. Run full processing pipeline
```bash
make run-pipeline  # Bronze→Silver→Gold→Warehouse→dbt
```

### 7. Connect Power BI
See `powerbi/README.md` for step-by-step dashboard setup.

### 8. View analytics report
```bash
make analytics
```

---

## Project Structure

```
banking-lakehouse-pipeline/
├── scripts/
│   ├── source_schema.sql           # SQL Server banking schema
│   ├── seed_sqlserver.py           # Faker data seeder (100K transactions)
│   └── enable_cdc.py               # Enable CDC on SQL Server tables
├── cdc/
│   └── debezium/
│       └── register_connector.py   # Register Debezium SQL Server connector
├── ingestion/
│   └── event_consumer.py           # Kafka CDC events → Delta Bronze
├── processing/
│   ├── bronze_to_silver/
│   │   ├── clean_transactions.py   # PySpark: parse, clean, MERGE upsert
│   │   └── clean_accounts.py       # PySpark: SCD Type 2 for accounts
│   └── silver_to_gold/
│       └── aggregate_metrics.py    # PySpark: fraud signals, CLV, AML
├── data_quality/
│   └── validate.py                 # Quality gates (transactions, accounts, customers)
├── warehouse/
│   ├── schemas/                    # DDL: staging, dwh (star schema), analytics views
│   └── loaders/
│       └── synapse_loader.py       # Gold Delta → Synapse/PostgreSQL loader
├── dbt/
│   └── models/
│       ├── staging/                # Typed views from staging schema
│       └── marts/
│           ├── finance/            # fct_transactions, daily_transaction_summary
│           ├── risk/               # fraud_signals
│           └── customer/           # customer_360
├── airflow/dags/
│   ├── cdc_pipeline_dag.py         # Hourly: CDC health → Silver → Gold → dbt
│   └── batch_reconciliation_dag.py # Daily: reconcile, vacuum Delta, anomaly check
├── analytics/
│   └── reports.py                  # Console analytics report
├── powerbi/
│   └── README.md                   # Power BI connection + dashboard guide
├── terraform/                      # Azure IaC (ADLS, Synapse, Event Hubs, Key Vault)
└── .github/workflows/ci.yml        # Lint, pytest, dbt compile, terraform validate
```

---

## Azure Production Deployment

```bash
cd terraform
cp terraform.tfvars.example terraform.tfvars
# Fill in: synapse_admin_password, sqlserver_admin_password

terraform init
terraform plan
terraform apply
```

Update `.env` with Azure endpoints and run:
```bash
ENVIRONMENT=prod python -m ingestion.event_consumer
```

---

## Running Tests

```bash
make test
```
