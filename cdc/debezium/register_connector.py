"""
Register the Debezium SQL Server connector via Kafka Connect REST API.
Captures CDC events from: customers, accounts, transactions, merchants.
"""
import os
import json
import time
import requests
from dotenv import load_dotenv
from loguru import logger

load_dotenv()

CONNECT_URL = os.getenv("KAFKA_CONNECT_URL", "http://localhost:8083")

CONNECTOR_CONFIG = {
    "name": "banking-sqlserver-cdc",
    "config": {
        "connector.class": "io.debezium.connector.sqlserver.SqlServerConnector",

        # Source SQL Server
        "database.hostname":    os.getenv("SQLSERVER_HOST", "sqlserver"),
        "database.port":        os.getenv("SQLSERVER_PORT", "1433"),
        "database.user":        os.getenv("SQLSERVER_USER", "sa"),
        "database.password":    os.getenv("SQLSERVER_PASSWORD", "Banking@123"),
        "database.names":       os.getenv("SQLSERVER_DB", "banking"),

        # Tables to capture
        "table.include.list": "banking.dbo.customers,banking.dbo.accounts,banking.dbo.transactions,banking.dbo.merchants",

        # Topic naming: banking.dbo.<table>
        "topic.prefix": "banking",

        # Schema history (internal Kafka topic)
        "schema.history.internal.kafka.bootstrap.servers": "kafka:29092",
        "schema.history.internal.kafka.topic": "schema-history.banking",

        # Avro serialization via Schema Registry
        "key.converter":   "io.confluent.connect.avro.AvroConverter",
        "value.converter": "io.confluent.connect.avro.AvroConverter",
        "key.converter.schema.registry.url":   "http://schema-registry:8081",
        "value.converter.schema.registry.url": "http://schema-registry:8081",

        # CDC behavior
        "snapshot.mode":                "initial",          # full snapshot on first run
        "decimal.handling.mode":        "double",
        "time.precision.mode":          "connect",
        "tombstones.on.delete":         "true",             # emit tombstone on DELETE
        "poll.interval.ms":             "1000",
        "max.batch.size":               "2048",
        "heartbeat.interval.ms":        "10000",
    }
}


def wait_for_connect(retries=15, delay=5):
    """Wait for Kafka Connect to be ready."""
    for i in range(retries):
        try:
            r = requests.get(f"{CONNECT_URL}/connectors", timeout=5)
            if r.status_code == 200:
                logger.success("Kafka Connect is ready")
                return True
        except Exception:
            pass
        logger.info(f"Waiting for Kafka Connect... ({i+1}/{retries})")
        time.sleep(delay)
    raise RuntimeError("Kafka Connect did not become ready in time")


def register_connector():
    wait_for_connect()

    # Check if connector already exists
    r = requests.get(f"{CONNECT_URL}/connectors/banking-sqlserver-cdc")
    if r.status_code == 200:
        logger.warning("Connector already exists — deleting and re-creating...")
        requests.delete(f"{CONNECT_URL}/connectors/banking-sqlserver-cdc")
        time.sleep(2)

    # Register
    logger.info("Registering Debezium SQL Server connector...")
    r = requests.post(
        f"{CONNECT_URL}/connectors",
        headers={"Content-Type": "application/json"},
        data=json.dumps(CONNECTOR_CONFIG),
        timeout=30,
    )

    if r.status_code in (200, 201):
        logger.success("Connector registered successfully!")
        logger.info("CDC Topics being created:")
        for table in ["customers", "accounts", "transactions", "merchants"]:
            logger.info(f"  → banking.dbo.{table}")
    else:
        logger.error(f"Failed to register connector: {r.status_code} — {r.text}")
        raise RuntimeError(f"Connector registration failed: {r.text}")


def check_connector_status():
    r = requests.get(f"{CONNECT_URL}/connectors/banking-sqlserver-cdc/status")
    if r.status_code == 200:
        status = r.json()
        logger.info(f"Connector state: {status['connector']['state']}")
        for task in status.get("tasks", []):
            logger.info(f"  Task {task['id']}: {task['state']}")
    else:
        logger.warning("Could not get connector status")


if __name__ == "__main__":
    register_connector()
    time.sleep(3)
    check_connector_status()
