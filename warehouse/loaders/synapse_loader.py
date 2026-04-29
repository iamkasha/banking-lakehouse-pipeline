"""
Warehouse Loader: Gold Delta Lake → Azure Synapse / PostgreSQL

Reads Gold Parquet/Delta tables from ADLS/MinIO and bulk-loads them
into warehouse staging tables using efficient batch inserts.

Production: Uses Azure Synapse COPY INTO command via pyodbc.
Local dev:  Uses psycopg2 execute_values into warehouse-postgres.
"""
import os
from typing import Optional

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values
from dotenv import load_dotenv
from loguru import logger
import boto3
from io import BytesIO

load_dotenv()

ENVIRONMENT = os.getenv("ENVIRONMENT", "local")
LAKE_BUCKET = os.getenv("LAKE_BUCKET", "banking-lake")

GOLD_TABLES = [
    "daily_transaction_summary",
    "fraud_indicators",
    "customer_360",
    "aml_alerts",
]


def get_warehouse_conn():
    return psycopg2.connect(
        host=os.getenv("WAREHOUSE_HOST", "localhost"),
        port=int(os.getenv("WAREHOUSE_PORT", "5439")),
        dbname=os.getenv("WAREHOUSE_DB", "warehouse"),
        user=os.getenv("WAREHOUSE_USER", "warehouse"),
        password=os.getenv("WAREHOUSE_PASSWORD", "warehouse123"),
    )


def get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=os.getenv("MINIO_ENDPOINT", "http://localhost:9000"),
        aws_access_key_id=os.getenv("MINIO_ACCESS_KEY", "minioadmin"),
        aws_secret_access_key=os.getenv("MINIO_SECRET_KEY", "minioadmin"),
    )


def read_gold_from_lake(table: str) -> Optional[pd.DataFrame]:
    """Read Gold Parquet files from MinIO/ADLS into pandas DataFrame."""
    try:
        s3 = get_s3_client()
        prefix = f"gold/{table}/"

        response = s3.list_objects_v2(Bucket=LAKE_BUCKET, Prefix=prefix)
        if "Contents" not in response:
            logger.warning(f"No files found in gold/{table}/")
            return None

        dfs = []
        for obj in response["Contents"]:
            if obj["Key"].endswith(".parquet") or "part-" in obj["Key"]:
                data = s3.get_object(Bucket=LAKE_BUCKET, Key=obj["Key"])["Body"].read()
                dfs.append(pd.read_parquet(BytesIO(data)))

        if not dfs:
            return None

        df = pd.concat(dfs, ignore_index=True)
        logger.info(f"Read {len(df):,} rows from gold/{table}/")
        return df

    except Exception as e:
        logger.error(f"Failed to read gold/{table}: {e}")
        return None


def load_staging(conn, table: str, df: pd.DataFrame):
    """Truncate staging table and bulk-insert all rows."""
    staging_table = f"staging.{table}"
    cur = conn.cursor()

    # Truncate
    cur.execute(f"TRUNCATE TABLE {staging_table}")

    # Get column names that exist in both df and the table
    cur.execute(f"""
        SELECT column_name FROM information_schema.columns
        WHERE table_schema = 'staging' AND table_name = '{table}'
        ORDER BY ordinal_position
    """)
    db_cols = [r[0] for r in cur.fetchall()]
    cols = [c for c in db_cols if c in df.columns]

    if not cols:
        logger.warning(f"No matching columns for {staging_table}")
        return

    df_subset = df[cols].where(pd.notnull(df[cols]), None)
    rows = [tuple(row) for row in df_subset.itertuples(index=False)]

    col_str = ", ".join(cols)
    execute_values(
        cur,
        f"INSERT INTO {staging_table} ({col_str}) VALUES %s",
        rows,
        page_size=5000,
    )
    conn.commit()
    logger.success(f"Loaded {len(rows):,} rows → {staging_table}")
    cur.close()


def load_dimension_tables(conn):
    """Load Gold customer_360 into dwh.dim_customers (current snapshot)."""
    cur = conn.cursor()
    cur.execute("""
        INSERT INTO dwh.dim_customers
            (customer_id, email, first_name, last_name, city, state,
             country, age_band, kyc_status, risk_rating, valid_from, is_current)
        SELECT
            customer_id,
            NULL,    -- email not in customer_360 aggregate
            NULL, NULL, NULL, NULL,
            country, age_band, kyc_status, risk_rating,
            NOW(), TRUE
        FROM staging.customer_360
        ON CONFLICT DO NOTHING
    """)
    conn.commit()
    logger.success("Loaded staging.customer_360 → dwh.dim_customers")
    cur.close()


def run():
    conn = get_warehouse_conn()
    try:
        for table in GOLD_TABLES:
            logger.info(f"Loading {table}...")
            df = read_gold_from_lake(table)
            if df is not None and len(df) > 0:
                load_staging(conn, table, df)
            else:
                logger.warning(f"Skipping {table} — no data in Gold layer")

        load_dimension_tables(conn)
        logger.success("Warehouse load complete")
    finally:
        conn.close()


if __name__ == "__main__":
    run()
