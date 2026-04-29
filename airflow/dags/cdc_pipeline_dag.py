"""
DAG: banking_cdc_pipeline
Schedule: Hourly

Orchestrates the CDC-driven banking data pipeline:
  1. Check Debezium connector health
  2. Bronze → Silver (clean transactions + accounts SCD2)
  3. Data Quality gate
  4. Silver → Gold (aggregates + fraud signals + AML)
  5. Load Gold → Warehouse (Synapse/PostgreSQL)
  6. dbt run (marts: finance, risk, customer)
  7. dbt test
"""
import sys

sys.path.insert(0, "/opt/airflow")

from datetime import timedelta  # noqa: E402

from airflow import DAG  # noqa: E402
from airflow.operators.bash import BashOperator  # noqa: E402
from airflow.operators.python import PythonOperator, ShortCircuitOperator  # noqa: E402
from airflow.utils.dates import days_ago  # noqa: E402
from cdc.debezium.register_connector import check_connector_status  # noqa: E402
from data_quality.validate import run_validation  # noqa: E402
from processing.bronze_to_silver.clean_transactions import run as clean_transactions  # noqa: E402
from processing.bronze_to_silver.clean_accounts import run as clean_accounts  # noqa: E402
from processing.silver_to_gold.aggregate_metrics import run as aggregate  # noqa: E402
from warehouse.loaders.synapse_loader import run as load_warehouse  # noqa: E402

default_args = {
    "owner":            "data-engineering",
    "retries":          2,
    "retry_delay":      timedelta(minutes=3),
    "email_on_failure": False,
}


def check_cdc_health(**context):
    """Verify Debezium connector is running before processing."""
    import requests
    import os
    url = os.getenv("KAFKA_CONNECT_URL", "http://kafka-connect:8083")
    try:
        r = requests.get(f"{url}/connectors/banking-sqlserver-cdc/status", timeout=10)
        if r.status_code == 200:
            state = r.json()["connector"]["state"]
            if state == "RUNNING":
                return True
            raise ValueError(f"Connector state: {state}")
        raise ValueError(f"Connector not found: {r.status_code}")
    except Exception as e:
        raise RuntimeError(f"CDC health check failed: {e}")


def quality_gate(**context):
    """Load sample from staging and run DQ checks."""
    import os
    import pandas as pd
    import psycopg2
    conn = psycopg2.connect(
        host=os.getenv("WAREHOUSE_HOST", "warehouse-postgres"),
        port=int(os.getenv("WAREHOUSE_PORT", "5439")),
        dbname=os.getenv("WAREHOUSE_DB", "warehouse"),
        user=os.getenv("WAREHOUSE_USER", "warehouse"),
        password=os.getenv("WAREHOUSE_PASSWORD", "warehouse123"),
    )
    txn_df  = pd.read_sql("SELECT * FROM staging.transactions LIMIT 50000", conn)
    acct_df = pd.read_sql("SELECT * FROM staging.accounts_history WHERE is_current LIMIT 10000", conn)
    cust_df = pd.read_sql("SELECT * FROM staging.customers LIMIT 10000", conn)
    conn.close()
    run_validation(txn_df, acct_df, cust_df)


with DAG(
    dag_id="banking_cdc_pipeline",
    default_args=default_args,
    description="CDC-driven banking lakehouse pipeline",
    schedule_interval="@hourly",
    start_date=days_ago(1),
    catchup=False,
    tags=["banking", "cdc", "delta-lake", "azure"],
) as dag:

    t1_cdc_health = ShortCircuitOperator(
        task_id="check_cdc_health",
        python_callable=check_cdc_health,
    )

    t2_clean_transactions = PythonOperator(
        task_id="bronze_to_silver_transactions",
        python_callable=clean_transactions,
    )

    t3_clean_accounts = PythonOperator(
        task_id="bronze_to_silver_accounts_scd2",
        python_callable=clean_accounts,
    )

    t4_quality = PythonOperator(
        task_id="data_quality_gate",
        python_callable=quality_gate,
    )

    t5_aggregate = PythonOperator(
        task_id="silver_to_gold_aggregates",
        python_callable=aggregate,
    )

    t6_load_warehouse = PythonOperator(
        task_id="load_warehouse",
        python_callable=load_warehouse,
    )

    t7_dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command="cd /opt/airflow/dbt && dbt run --profiles-dir . --no-write-json",
    )

    t8_dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command="cd /opt/airflow/dbt && dbt test --profiles-dir . --no-write-json",
    )

    # ── Dependencies ──────────────────────────────────────────────────────────
    t1_cdc_health >> [t2_clean_transactions, t3_clean_accounts]
    [t2_clean_transactions, t3_clean_accounts] >> t4_quality
    t4_quality >> t5_aggregate >> t6_load_warehouse >> t7_dbt_run >> t8_dbt_test
