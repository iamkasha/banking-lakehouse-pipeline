"""
PySpark Job: Bronze → Silver — Accounts & Customers (SCD Type 2)

Implements Slowly Changing Dimension Type 2 for accounts:
  - Every account UPDATE from CDC creates a new row with valid_from/valid_to
  - Previous row gets valid_to set to the update timestamp
  - is_current flag marks the latest version

This gives a full history of account changes — balance updates, status changes,
credit limit adjustments — which is critical for audit and regulatory reporting.
"""
import os

from delta.tables import DeltaTable
from dotenv import load_dotenv
from loguru import logger
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType, StringType, StructField, StructType, TimestampType

load_dotenv()

LAKE_BASE = "s3a://banking-lake"
BRONZE    = f"{LAKE_BASE}/bronze"
SILVER    = f"{LAKE_BASE}/silver"


def build_spark() -> SparkSession:
    minio_endpoint   = os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
    minio_access_key = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
    minio_secret_key = os.getenv("MINIO_SECRET_KEY", "minioadmin")
    return (
        SparkSession.builder
        .appName("banking-bronze-to-silver-accounts")
        .config("spark.hadoop.fs.s3a.endpoint",          minio_endpoint)
        .config("spark.hadoop.fs.s3a.access.key",        minio_access_key)
        .config("spark.hadoop.fs.s3a.secret.key",        minio_secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl",
                "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.sql.extensions",
                "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.jars.packages",
                "io.delta:delta-core_2.12:2.4.0,"
                "org.apache.hadoop:hadoop-aws:3.3.4,"
                "com.amazonaws:aws-java-sdk-bundle:1.12.262")
        .master("local[*]")
        .getOrCreate()
    )


# ── Customers ─────────────────────────────────────────────────────────────────
def clean_customers(spark: SparkSession) -> DataFrame:
    raw = (
        spark.read.format("delta")
        .load(f"{BRONZE}/customers")
        .filter(F.col("op").isin(["c", "u", "r"]))
    )
    return (
        raw
        .withColumn("payload", F.from_json(F.col("value"),
                    F.schema_of_json(raw.select("value").first()[0])))
        .select(
            F.col("payload.after.customer_id").alias("customer_id"),
            F.lower(F.trim(F.col("payload.after.email"))).alias("email"),
            F.initcap(F.col("payload.after.first_name")).alias("first_name"),
            F.initcap(F.col("payload.after.last_name")).alias("last_name"),
            F.col("payload.after.phone").alias("phone"),
            F.to_date(F.col("payload.after.date_of_birth")).alias("date_of_birth"),
            F.col("payload.after.city").alias("city"),
            F.upper(F.col("payload.after.state")).alias("state"),
            F.upper(F.col("payload.after.country")).alias("country"),
            F.col("payload.after.kyc_status").alias("kyc_status"),
            F.col("payload.after.risk_rating").alias("risk_rating"),
            F.to_timestamp(F.col("payload.after.created_at")).alias("created_at"),
            F.to_timestamp(F.col("payload.after.updated_at")).alias("updated_at"),
            F.current_timestamp().alias("_processed_at"),
        )
        .filter(F.col("customer_id").isNotNull())
        .dropDuplicates(["customer_id"])
        # Derived
        .withColumn("age",
                    F.floor(F.datediff(F.current_date(), F.col("date_of_birth")) / 365))
        .withColumn("age_band",
                    F.when(F.col("age") < 30, "18-29")
                     .when(F.col("age") < 45, "30-44")
                     .when(F.col("age") < 60, "45-59")
                     .otherwise("60+"))
    )


# ── Accounts with SCD Type 2 ──────────────────────────────────────────────────
def clean_accounts(spark: SparkSession) -> DataFrame:
    """Parse Bronze accounts CDC events into clean account records."""
    raw = (
        spark.read.format("delta")
        .load(f"{BRONZE}/accounts")
    )
    return (
        raw
        .withColumn("payload", F.from_json(F.col("value"),
                    F.schema_of_json(raw.filter(
                        F.col("op").isin(["c", "u", "r"])).select("value").first()[0])))
        .select(
            F.col("payload.after.account_id").alias("account_id"),
            F.col("payload.after.customer_id").alias("customer_id"),
            F.col("payload.after.account_number").alias("account_number"),
            F.col("payload.after.account_type").alias("account_type"),
            F.col("payload.after.balance").cast(DecimalType(18, 2)).alias("balance"),
            F.col("payload.after.credit_limit").cast(DecimalType(18, 2)).alias("credit_limit"),
            F.col("payload.after.currency").alias("currency"),
            F.col("payload.after.status").alias("status"),
            F.to_date(F.col("payload.after.opened_date")).alias("opened_date"),
            F.col("payload.after.branch_code").alias("branch_code"),
            F.col("op"),
            F.to_timestamp(F.col("ingested_at")).alias("ingested_at"),
        )
        .filter(F.col("account_id").isNotNull())
    )


def apply_scd2_accounts(spark: SparkSession, incoming: DataFrame):
    """
    Slowly Changing Dimension Type 2 MERGE for accounts.

    For each UPDATE:
    1. Expire the current row (set valid_to = now, is_current = false)
    2. Insert new row (valid_from = now, is_current = true)

    Result: Full history of every balance, status, credit limit change.
    """
    silver_path = f"{SILVER}/accounts_history"
    now = F.current_timestamp()

    # Prepare incoming with SCD2 columns
    new_rows = (
        incoming
        .filter(F.col("op").isin(["c", "r"]))   # new accounts
        .withColumn("valid_from",   now)
        .withColumn("valid_to",     F.lit(None).cast(TimestampType()))
        .withColumn("is_current",   F.lit(True))
        .withColumn("_processed_at", now)
        .drop("op", "ingested_at")
    )

    updates = (
        incoming
        .filter(F.col("op") == "u")              # account updates
        .withColumn("valid_from",   now)
        .withColumn("valid_to",     F.lit(None).cast(TimestampType()))
        .withColumn("is_current",   F.lit(True))
        .withColumn("_processed_at", now)
        .drop("op", "ingested_at")
    )

    if DeltaTable.isDeltaTable(spark, silver_path):
        silver = DeltaTable.forPath(spark, silver_path)

        # Step 1: Expire current rows that have an update coming
        silver.alias("target").merge(
            updates.alias("source"),
            "target.account_id = source.account_id AND target.is_current = true"
        ).whenMatchedUpdate(set={
            "valid_to":   "source.valid_from",
            "is_current": "false",
        }).execute()

        # Step 2: Insert new version rows
        all_new = new_rows.union(updates)
        all_new.write.format("delta").mode("append").save(silver_path)

        logger.success(f"SCD2 MERGE complete → {silver_path}")
    else:
        all_rows = new_rows.union(updates) if updates.count() > 0 else new_rows
        (
            all_rows.write
            .format("delta")
            .mode("overwrite")
            .partitionBy("account_type")
            .save(silver_path)
        )
        logger.success(f"Initial SCD2 write → {silver_path}")


def run():
    spark = build_spark()
    try:
        logger.info("Processing customers Bronze → Silver...")
        customers = clean_customers(spark)
        (
            customers.write.format("delta")
            .mode("overwrite")
            .save(f"{SILVER}/customers")
        )
        logger.success(f"Silver customers: {customers.count():,} rows")

        logger.info("Processing accounts Bronze → Silver (SCD Type 2)...")
        accounts = clean_accounts(spark)
        apply_scd2_accounts(spark, accounts)
        logger.success("Accounts SCD2 complete")

    finally:
        spark.stop()


if __name__ == "__main__":
    run()
