"""
DAG: banking_batch_reconciliation
Schedule: Daily @ 01:00 UTC

Nightly reconciliation and housekeeping:
  1. Reconcile transaction counts (source vs warehouse)
  2. Vacuum Delta tables (reclaim space, optimize)
  3. Run full dbt test suite
  4. Generate analytics report
  5. Alert on anomalies (high fraud rate, large AML alerts)
"""
import sys

sys.path.insert(0, "/opt/airflow")

from datetime import timedelta  # noqa: E402

from airflow import DAG  # noqa: E402
from airflow.operators.bash import BashOperator  # noqa: E402
from airflow.operators.python import PythonOperator  # noqa: E402
from airflow.utils.dates import days_ago  # noqa: E402

default_args = {
    "owner":            "data-engineering",
    "retries":          1,
    "retry_delay":      timedelta(minutes=5),
    "email_on_failure": False,
}


def reconcile_counts(**context):
    """Compare transaction counts between SQL Server source and warehouse."""
    import os
    import pymssql
    import psycopg2
    from loguru import logger

    # Source count
    src_conn = pymssql.connect(
        server=os.getenv("SQLSERVER_HOST", "sqlserver"),
        database="banking",
        user="sa",
        password=os.getenv("SQLSERVER_PASSWORD", "Banking@123"),
    )
    src_cur = src_conn.cursor()
    src_cur.execute("SELECT COUNT(*) FROM dbo.transactions WHERE created_at >= DATEADD(day,-1,GETUTCDATE())")
    src_count = src_cur.fetchone()[0]
    src_conn.close()

    # Warehouse count
    wh_conn = psycopg2.connect(
        host=os.getenv("WAREHOUSE_HOST", "warehouse-postgres"),
        port=5439, dbname="warehouse",
        user="warehouse", password=os.getenv("WAREHOUSE_PASSWORD", "warehouse123"),
    )
    wh_cur = wh_conn.cursor()
    wh_cur.execute("SELECT COUNT(*) FROM staging.transactions WHERE tx_date >= CURRENT_DATE - 1")
    wh_count = wh_cur.fetchone()[0]
    wh_conn.close()

    drift_pct = abs(src_count - wh_count) / max(src_count, 1) * 100
    logger.info(f"Source: {src_count:,} | Warehouse: {wh_count:,} | Drift: {drift_pct:.2f}%")

    if drift_pct > 5:
        raise ValueError(f"Data drift too high: {drift_pct:.2f}% (threshold: 5%)")
    logger.success(f"Reconciliation passed — drift: {drift_pct:.2f}%")


def check_fraud_anomalies(**context):
    """Alert if today's fraud flag rate is unusually high (>2x baseline)."""
    import os
    import psycopg2
    from loguru import logger

    conn = psycopg2.connect(
        host=os.getenv("WAREHOUSE_HOST", "warehouse-postgres"),
        port=5439, dbname="warehouse",
        user="warehouse", password=os.getenv("WAREHOUSE_PASSWORD", "warehouse123"),
    )
    cur = conn.cursor()
    cur.execute("""
        SELECT
            AVG(flag_rate_pct) AS baseline,
            MAX(CASE WHEN tx_date = CURRENT_DATE - 1 THEN flag_rate_pct END) AS yesterday
        FROM staging.daily_transaction_summary
        WHERE tx_date >= CURRENT_DATE - 30
    """)
    row = cur.fetchone()
    conn.close()

    if row and row[0] and row[1]:
        baseline, yesterday = float(row[0]), float(row[1])
        if yesterday > baseline * 2:
            logger.warning(
                f"FRAUD ANOMALY: Yesterday flag rate {yesterday:.2f}% "
                f"is {yesterday/baseline:.1f}x baseline ({baseline:.2f}%)"
            )
        else:
            logger.success(f"Fraud rate normal: {yesterday:.2f}% (baseline: {baseline:.2f}%)")


def generate_report(**context):
    """Print daily analytics summary."""
    import sys
    sys.path.insert(0, "/opt/airflow")
    from analytics.reports import print_report
    print_report()


with DAG(
    dag_id="banking_batch_reconciliation",
    default_args=default_args,
    description="Nightly reconciliation, DQ, and anomaly detection",
    schedule_interval="0 1 * * *",
    start_date=days_ago(1),
    catchup=False,
    tags=["banking", "reconciliation", "monitoring"],
) as dag:

    t1_reconcile = PythonOperator(
        task_id="reconcile_source_warehouse",
        python_callable=reconcile_counts,
    )

    t2_vacuum = BashOperator(
        task_id="optimize_delta_tables",
        bash_command="""
            python3 -c "
from delta.tables import DeltaTable
from processing.bronze_to_silver.clean_transactions import build_spark
spark = build_spark()
for path in ['silver/transactions','silver/accounts_history','gold/daily_transaction_summary']:
    try:
        dt = DeltaTable.forPath(spark, f's3a://banking-lake/{path}')
        dt.vacuum(168)   # retain 7 days
        dt.optimize().executeCompaction()
        print(f'Optimized: {path}')
    except Exception as e:
        print(f'Skip {path}: {e}')
spark.stop()
"
        """,
    )

    t3_dbt_test = BashOperator(
        task_id="dbt_full_test_suite",
        bash_command="cd /opt/airflow/dbt && dbt test --profiles-dir . --no-write-json",
    )

    t4_fraud_check = PythonOperator(
        task_id="check_fraud_anomalies",
        python_callable=check_fraud_anomalies,
    )

    t5_report = PythonOperator(
        task_id="generate_daily_report",
        python_callable=generate_report,
    )

    t1_reconcile >> t2_vacuum >> t3_dbt_test >> t4_fraud_check >> t5_report
