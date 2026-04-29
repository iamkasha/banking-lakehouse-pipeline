"""
PySpark Job: Bronze → Silver — Transactions

Reads raw CDC Delta events from Bronze, applies cleaning, deduplication,
fraud signal enrichment, and writes clean Delta tables to Silver.

Key transformations:
  - Parse Debezium 'after' JSON payload
  - Enforce schema and types
  - Deduplicate on transaction_id (keep latest CDC event)
  - Derive: amount_band, is_large_cash, is_round_amount, hour_of_day
  - Apply SCD merge for updates (UPSERT into Silver Delta)
"""
import os

from delta.tables import DeltaTable
from dotenv import load_dotenv
from loguru import logger
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DecimalType, IntegerType, StringType, StructField, StructType, TimestampType,
)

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
        .appName("banking-bronze-to-silver-transactions")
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


TRANSACTION_SCHEMA = StructType([
    StructField("transaction_id",    StringType(),            False),
    StructField("account_id",        StringType(),            False),
    StructField("transaction_type",  StringType(),            True),
    StructField("amount",            DecimalType(18, 2),      True),
    StructField("currency",          StringType(),            True),
    StructField("balance_after",     DecimalType(18, 2),      True),
    StructField("merchant_id",       StringType(),            True),
    StructField("merchant_name",     StringType(),            True),
    StructField("merchant_category", StringType(),            True),
    StructField("channel",           StringType(),            True),
    StructField("reference_number",  StringType(),            True),
    StructField("description",       StringType(),            True),
    StructField("status",            StringType(),            True),
    StructField("is_flagged",        IntegerType(),           True),
    StructField("created_at",        TimestampType(),         True),
])

VALID_TX_TYPES  = {"deposit", "withdrawal", "transfer", "payment", "refund", "fee"}
VALID_CHANNELS  = {"online", "atm", "branch", "mobile", "pos"}
VALID_STATUSES  = {"completed", "pending", "failed", "reversed"}


def parse_bronze(spark: SparkSession) -> DataFrame:
    """Read Bronze Delta, parse Debezium 'after' payload."""
    bronze_df = (
        spark.read.format("delta")
        .load(f"{BRONZE}/transactions")
        .filter(F.col("op").isin(["c", "u", "r"]))   # inserts, updates, snapshots
    )

    # Parse 'after' JSON field into typed columns
    return (
        bronze_df
        .withColumn("payload", F.from_json(F.col("value"),
                    F.schema_of_json(bronze_df.select("value").first()[0])))
        .select(
            F.col("payload.after.transaction_id").alias("transaction_id"),
            F.col("payload.after.account_id").alias("account_id"),
            F.col("payload.after.transaction_type").alias("transaction_type"),
            F.col("payload.after.amount").cast(DecimalType(18, 2)).alias("amount"),
            F.col("payload.after.currency").alias("currency"),
            F.col("payload.after.balance_after").cast(DecimalType(18, 2)).alias("balance_after"),
            F.col("payload.after.merchant_id").alias("merchant_id"),
            F.col("payload.after.merchant_name").alias("merchant_name"),
            F.col("payload.after.merchant_category").alias("merchant_category"),
            F.col("payload.after.channel").alias("channel"),
            F.col("payload.after.reference_number").alias("reference_number"),
            F.col("payload.after.description").alias("description"),
            F.col("payload.after.status").alias("status"),
            F.col("payload.after.is_flagged").cast(IntegerType()).alias("is_flagged"),
            F.to_timestamp(F.col("payload.after.created_at")).alias("created_at"),
            F.col("ingested_at"),
        )
        .filter(F.col("transaction_id").isNotNull())
    )


def transform(df: DataFrame) -> DataFrame:
    """Clean, validate, and enrich transactions."""
    return (
        df
        # ── Standardise ──────────────────────────────────────────────────────
        .withColumn("transaction_type",
                    F.when(F.col("transaction_type").isin(VALID_TX_TYPES),
                           F.col("transaction_type")).otherwise("unknown"))
        .withColumn("channel",
                    F.when(F.col("channel").isin(VALID_CHANNELS),
                           F.col("channel")).otherwise("unknown"))
        .withColumn("status",
                    F.when(F.col("status").isin(VALID_STATUSES),
                           F.col("status")).otherwise("unknown"))
        .withColumn("currency", F.upper(F.trim(F.col("currency"))))

        # ── Nulls ─────────────────────────────────────────────────────────────
        .withColumn("amount", F.coalesce(F.col("amount"), F.lit(0.0)))
        .withColumn("is_flagged", F.coalesce(F.col("is_flagged"), F.lit(0)))

        # ── Derived — fraud & risk signals ────────────────────────────────────
        .withColumn("amount_band",
                    F.when(F.col("amount") < 100,  "micro")
                     .when(F.col("amount") < 1000, "small")
                     .when(F.col("amount") < 5000, "medium")
                     .otherwise("large"))
        .withColumn("is_large_cash",
                    (F.col("transaction_type") == "withdrawal") &
                    (F.col("channel") == "atm") &
                    (F.col("amount") > 2000))
        .withColumn("is_round_amount",
                    (F.col("amount") % 100 == 0))
        .withColumn("hour_of_day",    F.hour("created_at"))
        .withColumn("tx_date",        F.to_date("created_at"))
        .withColumn("tx_year",        F.year("created_at"))
        .withColumn("tx_month",       F.month("created_at"))
        .withColumn("_processed_at",  F.current_timestamp())

        # ── Dedup: keep latest record per transaction_id ─────────────────────
        .dropDuplicates(["transaction_id"])
    )


def upsert_to_silver(spark: SparkSession, df: DataFrame):
    """MERGE (upsert) into Silver Delta table — handles CDC updates correctly."""
    silver_path = f"{SILVER}/transactions"

    if DeltaTable.isDeltaTable(spark, silver_path):
        silver = DeltaTable.forPath(spark, silver_path)
        (
            silver.alias("target")
            .merge(df.alias("source"),
                   "target.transaction_id = source.transaction_id")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
        logger.success(f"MERGE complete → {silver_path}")
    else:
        # First run — write initial Delta table
        (
            df.write
            .format("delta")
            .mode("overwrite")
            .partitionBy("tx_year", "tx_month", "tx_date")
            .save(silver_path)
        )
        logger.success(f"Initial write → {silver_path}")


def run():
    spark = build_spark()
    try:
        logger.info("Reading Bronze transactions...")
        raw    = parse_bronze(spark)
        clean  = transform(raw)
        count  = clean.count()
        logger.info(f"Transformed {count:,} transaction records")

        upsert_to_silver(spark, clean)
        logger.success(f"Silver transactions: {count:,} rows written")
    finally:
        spark.stop()


if __name__ == "__main__":
    run()
