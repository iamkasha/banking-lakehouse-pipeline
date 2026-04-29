"""
PySpark Job: Silver → Gold — Business Aggregates

Reads cleaned Silver Delta tables and produces Gold-layer analytics:
  1. daily_transaction_summary  — volume, value, channel mix per day
  2. fraud_indicators           — flagged transactions + risk signals per account
  3. customer_360_base          — per-customer transaction summary for CLV/churn
  4. aml_alerts                 — large/structured/unusual transactions for compliance

All outputs are Delta tables in Gold, consumed by dbt and loaded to Synapse.
"""
import os

from dotenv import load_dotenv
from loguru import logger
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

load_dotenv()

LAKE_BASE = "s3a://banking-lake"
SILVER    = f"{LAKE_BASE}/silver"
GOLD      = f"{LAKE_BASE}/gold"


def build_spark() -> SparkSession:
    minio_endpoint   = os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
    minio_access_key = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
    minio_secret_key = os.getenv("MINIO_SECRET_KEY", "minioadmin")
    return (
        SparkSession.builder
        .appName("banking-silver-to-gold")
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


def build_daily_transaction_summary(txn: DataFrame) -> DataFrame:
    """
    Daily transaction KPIs by date + channel + transaction_type.
    Powers the main revenue/volume dashboard in Power BI.
    """
    completed = txn.filter(F.col("status") == "completed")
    return (
        completed
        .groupBy("tx_date", "channel", "transaction_type", "currency")
        .agg(
            F.count("transaction_id")           .alias("transaction_count"),
            F.sum("amount")                     .alias("total_amount"),
            F.avg("amount")                     .alias("avg_amount"),
            F.max("amount")                     .alias("max_amount"),
            F.countDistinct("account_id")       .alias("unique_accounts"),
            F.sum(F.col("is_flagged"))           .alias("flagged_count"),
            F.sum(F.when(F.col("is_large_cash"), 1).otherwise(0))
                                                .alias("large_cash_count"),
            F.sum(F.when(F.col("is_round_amount"), 1).otherwise(0))
                                                .alias("round_amount_count"),
        )
        .withColumn("flag_rate_pct",
                    F.round(F.col("flagged_count") / F.col("transaction_count") * 100, 2))
        .withColumn("_processed_at", F.current_timestamp())
    )


def build_fraud_indicators(txn: DataFrame) -> DataFrame:
    """
    Per-account fraud risk signals.
    Detects: velocity spikes, unusual hours, large cash, round amounts, high flag rates.
    """
    window_account = Window.partitionBy("account_id").orderBy("created_at") \
                           .rowsBetween(-30, 0)   # rolling 30-transaction window

    return (
        txn
        .filter(F.col("status") == "completed")
        .withColumn("rolling_avg_amount",
                    F.avg("amount").over(window_account))
        .withColumn("rolling_tx_count",
                    F.count("transaction_id").over(window_account))
        .withColumn("is_velocity_spike",
                    F.col("amount") > F.col("rolling_avg_amount") * 5)
        .withColumn("is_off_hours",
                    F.col("hour_of_day").isin(list(range(1, 5))))   # 1AM-4AM
        .groupBy("account_id", "tx_date")
        .agg(
            F.count("transaction_id")                       .alias("daily_tx_count"),
            F.sum("amount")                                 .alias("daily_amount"),
            F.sum(F.col("is_flagged"))                      .alias("flagged_count"),
            F.sum(F.when(F.col("is_velocity_spike"), 1)
                  .otherwise(0))                            .alias("velocity_spikes"),
            F.sum(F.when(F.col("is_large_cash"), 1)
                  .otherwise(0))                            .alias("large_cash_count"),
            F.sum(F.when(F.col("is_off_hours"), 1)
                  .otherwise(0))                            .alias("off_hours_count"),
            F.sum(F.when(F.col("is_round_amount"), 1)
                  .otherwise(0))                            .alias("round_amounts"),
        )
        .withColumn("risk_score",
                    F.col("flagged_count") * 3 +
                    F.col("velocity_spikes") * 2 +
                    F.col("large_cash_count") * 2 +
                    F.col("off_hours_count"))
        .withColumn("risk_tier",
                    F.when(F.col("risk_score") >= 10, "critical")
                     .when(F.col("risk_score") >= 5,  "high")
                     .when(F.col("risk_score") >= 2,  "medium")
                     .otherwise("low"))
        .withColumn("_processed_at", F.current_timestamp())
    )


def build_customer_360(txn: DataFrame, accounts: DataFrame,
                       customers: DataFrame) -> DataFrame:
    """
    Per-customer 360-degree view — feeds CLV, churn, and segmentation models.
    Joins current account snapshot with transaction history.
    """
    current_accounts = accounts.filter(F.col("is_current") == True)  # noqa: E712

    enriched = (
        txn
        .filter(F.col("status") == "completed")
        .join(current_accounts.select("account_id", "customer_id",
                                      "account_type", "balance", "status"),
              on="account_id", how="left")
        .join(customers.select("customer_id", "risk_rating",
                               "kyc_status", "age_band", "country"),
              on="customer_id", how="left")
    )

    return (
        enriched
        .groupBy("customer_id", "risk_rating", "kyc_status", "age_band", "country")
        .agg(
            F.count("transaction_id")           .alias("total_transactions"),
            F.sum("amount")                     .alias("total_spend"),
            F.avg("amount")                     .alias("avg_transaction_value"),
            F.countDistinct("account_id")       .alias("account_count"),
            F.min("tx_date")                    .alias("first_transaction_date"),
            F.max("tx_date")                    .alias("last_transaction_date"),
            F.countDistinct("merchant_category").alias("merchant_diversity"),
            F.sum(F.col("is_flagged"))          .alias("total_flagged"),
        )
        .withColumn("days_active",
                    F.datediff(F.col("last_transaction_date"),
                               F.col("first_transaction_date")))
        .withColumn("customer_segment",
                    F.when(F.col("total_spend") > 50000, "premium")
                     .when(F.col("total_spend") > 20000, "high_value")
                     .when(F.col("total_spend") > 5000,  "mid_value")
                     .otherwise("standard"))
        .withColumn("churn_risk",
                    F.when(F.datediff(F.current_date(),
                                      F.col("last_transaction_date")) > 90, "high")
                     .when(F.datediff(F.current_date(),
                                      F.col("last_transaction_date")) > 45, "medium")
                     .otherwise("low"))
        .withColumn("_processed_at", F.current_timestamp())
    )


def build_aml_alerts(txn: DataFrame) -> DataFrame:
    """
    Anti-Money Laundering indicators.
    Detects: large cash deposits, structuring patterns, rapid movement.
    """
    # Structuring: multiple transactions just under $10K in same day (common AML pattern)
    daily_window = Window.partitionBy("account_id", "tx_date")
    return (
        txn
        .filter(F.col("status") == "completed")
        .withColumn("daily_total",   F.sum("amount").over(daily_window))
        .withColumn("daily_tx_count", F.count("transaction_id").over(daily_window))
        .withColumn("is_structuring",
                    (F.col("amount").between(8000, 9999)) &
                    (F.col("daily_tx_count") >= 2))
        .withColumn("is_large_deposit",
                    (F.col("transaction_type") == "deposit") &
                    (F.col("amount") >= 10000))
        .withColumn("is_rapid_movement",
                    (F.col("daily_tx_count") >= 10) &
                    (F.col("daily_total") >= 20000))
        .filter(
            F.col("is_structuring") |
            F.col("is_large_deposit") |
            F.col("is_rapid_movement") |
            F.col("is_flagged")
        )
        .select(
            "transaction_id", "account_id", "tx_date", "amount",
            "transaction_type", "channel", "daily_total", "daily_tx_count",
            "is_structuring", "is_large_deposit", "is_rapid_movement",
            "is_flagged",
        )
        .withColumn("alert_type",
                    F.when(F.col("is_structuring"),    "STRUCTURING")
                     .when(F.col("is_large_deposit"),  "LARGE_DEPOSIT")
                     .when(F.col("is_rapid_movement"), "RAPID_MOVEMENT")
                     .otherwise("FLAGGED"))
        .withColumn("_processed_at", F.current_timestamp())
    )


def run():
    spark = build_spark()
    try:
        logger.info("Loading Silver tables...")
        txn       = spark.read.format("delta").load(f"{SILVER}/transactions")
        accounts  = spark.read.format("delta").load(f"{SILVER}/accounts_history")
        customers = spark.read.format("delta").load(f"{SILVER}/customers")

        # 1. Daily transaction summary
        logger.info("Building Gold: daily_transaction_summary...")
        daily = build_daily_transaction_summary(txn)
        daily.write.format("delta").mode("overwrite") \
             .partitionBy("tx_date").save(f"{GOLD}/daily_transaction_summary")
        logger.success(f"✓ daily_transaction_summary ({daily.count():,} rows)")

        # 2. Fraud indicators
        logger.info("Building Gold: fraud_indicators...")
        fraud = build_fraud_indicators(txn)
        fraud.write.format("delta").mode("overwrite") \
             .partitionBy("tx_date").save(f"{GOLD}/fraud_indicators")
        logger.success(f"✓ fraud_indicators ({fraud.count():,} rows)")

        # 3. Customer 360
        logger.info("Building Gold: customer_360...")
        c360 = build_customer_360(txn, accounts, customers)
        c360.write.format("delta").mode("overwrite") \
            .save(f"{GOLD}/customer_360")
        logger.success(f"✓ customer_360 ({c360.count():,} rows)")

        # 4. AML alerts
        logger.info("Building Gold: aml_alerts...")
        aml = build_aml_alerts(txn)
        aml.write.format("delta").mode("overwrite") \
           .partitionBy("tx_date").save(f"{GOLD}/aml_alerts")
        logger.success(f"✓ aml_alerts ({aml.count():,} rows)")

    finally:
        spark.stop()


if __name__ == "__main__":
    run()
