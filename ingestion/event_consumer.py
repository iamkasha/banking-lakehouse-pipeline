"""
CDC Event Consumer: Kafka → Delta Lake Bronze (ADLS / MinIO)

Reads Debezium CDC events from Kafka topics and writes them as
Delta Lake tables partitioned by date and operation type.

Topics consumed:
  banking.dbo.customers   → bronze/customers/
  banking.dbo.accounts    → bronze/accounts/
  banking.dbo.transactions → bronze/transactions/

Delta format enables:
  - ACID transactions on raw CDC events
  - Time travel (audit any point in history)
  - Schema evolution as source changes
"""
import os
import json
from datetime import datetime, timezone
from typing import Optional

from confluent_kafka import Consumer, KafkaError
from dotenv import load_dotenv
from loguru import logger

load_dotenv()

KAFKA_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
LAKE_BASE     = "s3a://banking-lake"
TOPICS        = [
    "banking.dbo.transactions",
    "banking.dbo.accounts",
    "banking.dbo.customers",
    "banking.dbo.merchants",
]


def build_spark():
    # Lazy import — PySpark not required at import time (keeps CI lightweight)
    from pyspark.sql import SparkSession  # noqa: PLC0415

    minio_endpoint   = os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
    minio_access_key = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
    minio_secret_key = os.getenv("MINIO_SECRET_KEY", "minioadmin")
    return (
        SparkSession.builder
        .appName("banking-cdc-consumer")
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


def table_from_topic(topic: str) -> str:
    """Extract table name from Debezium topic: banking.dbo.transactions → transactions"""
    return topic.split(".")[-1]


def parse_debezium_envelope(raw_value: str) -> Optional[dict]:
    """
    Debezium wraps CDC events in an envelope:
    {
      "before": {...},   # row state before change (null for inserts)
      "after":  {...},   # row state after change (null for deletes)
      "op":     "c",     # c=create, u=update, d=delete, r=snapshot
      "ts_ms":  1234567890
    }
    """
    if not raw_value:
        return None
    try:
        envelope = json.loads(raw_value)
        return {
            "before":    json.dumps(envelope.get("before")),
            "after":     json.dumps(envelope.get("after")),
            "op":        envelope.get("op", "r"),
            "source_ts": envelope.get("ts_ms"),
        }
    except Exception as e:
        logger.warning(f"Failed to parse Debezium envelope: {e}")
        return None


def flush_to_delta(spark, buffer: list, table: str):
    """Write buffered CDC events to Delta Lake Bronze."""
    # Lazy imports — PySpark not required at module import time
    from pyspark.sql import functions as F  # noqa: PLC0415
    from pyspark.sql.types import StringType, StructField, StructType  # noqa: PLC0415

    raw_schema = StructType([
        StructField("topic",       StringType(), True),
        StructField("partition",   StringType(), True),
        StructField("offset",      StringType(), True),
        StructField("key",         StringType(), True),
        StructField("value",       StringType(), True),  # Debezium envelope JSON
        StructField("op",          StringType(), True),  # c=create u=update d=delete r=read
        StructField("ingested_at", StringType(), True),
    ])

    if not buffer:
        return

    rows = []
    now  = datetime.now(timezone.utc).isoformat()
    for msg in buffer:
        parsed = parse_debezium_envelope(msg.get("value", "{}"))
        if not parsed:
            continue
        rows.append({
            "topic":       msg["topic"],
            "partition":   str(msg["partition"]),
            "offset":      str(msg["offset"]),
            "key":         msg.get("key", ""),
            "value":       msg.get("value", ""),
            "op":          parsed["op"],
            "ingested_at": now,
        })

    if not rows:
        return

    df = spark.createDataFrame(rows, schema=raw_schema)
    df = df.withColumn("ingest_date", F.to_date(F.col("ingested_at")))

    path = f"{LAKE_BASE}/bronze/{table}"
    (
        df.write
        .format("delta")
        .mode("append")
        .partitionBy("ingest_date", "op")
        .save(path)
    )
    logger.success(f"Flushed {len(rows)} CDC events → {path}")


def run(flush_every: int = 500, timeout_seconds: int = 30):
    """
    Consume CDC events from Kafka and write to Delta Lake Bronze.
    Flushes every `flush_every` messages or `timeout_seconds` seconds.
    """
    spark = build_spark()

    consumer = Consumer({
        "bootstrap.servers":  KAFKA_SERVERS,
        "group.id":           "banking-bronze-writer",
        "auto.offset.reset":  "earliest",
        "enable.auto.commit": True,
    })
    consumer.subscribe(TOPICS)

    logger.info(f"Consuming CDC events from topics: {TOPICS}")
    logger.info(f"Flushing every {flush_every} msgs or {timeout_seconds}s")

    buffers: dict = {table_from_topic(t): [] for t in TOPICS}
    last_flush = datetime.now(timezone.utc)

    try:
        while True:
            msg = consumer.poll(timeout=1.0)
            elapsed = (datetime.now(timezone.utc) - last_flush).seconds

            if msg is None:
                if elapsed >= timeout_seconds:
                    for table, buf in buffers.items():
                        flush_to_delta(spark, buf, table)
                        buffers[table] = []
                    last_flush = datetime.now(timezone.utc)
                continue

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                logger.error(f"Kafka error: {msg.error()}")
                continue

            table = table_from_topic(msg.topic())
            buffers[table].append({
                "topic":     msg.topic(),
                "partition": msg.partition(),
                "offset":    msg.offset(),
                "key":       msg.key().decode("utf-8") if msg.key() else None,
                "value":     msg.value().decode("utf-8") if msg.value() else None,
            })

            total = sum(len(b) for b in buffers.values())
            if total >= flush_every or elapsed >= timeout_seconds:
                for table, buf in buffers.items():
                    flush_to_delta(spark, buf, table)
                    buffers[table] = []
                last_flush = datetime.now(timezone.utc)

    except KeyboardInterrupt:
        logger.info("Shutting down consumer...")
        for table, buf in buffers.items():
            flush_to_delta(spark, buf, table)
    finally:
        consumer.close()
        spark.stop()


if __name__ == "__main__":
    run()
