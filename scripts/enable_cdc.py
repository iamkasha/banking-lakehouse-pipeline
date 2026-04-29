"""
Enable CDC (Change Data Capture) on SQL Server banking database.
Must be run AFTER seed_sqlserver.py and BEFORE registering the Debezium connector.
"""
import os
import pymssql
from dotenv import load_dotenv
from loguru import logger

load_dotenv()

CDC_TABLES = ["customers", "accounts", "transactions", "merchants"]


def get_conn():
    return pymssql.connect(
        server=os.getenv("SQLSERVER_HOST", "localhost"),
        port=int(os.getenv("SQLSERVER_PORT", "1433")),
        database=os.getenv("SQLSERVER_DB", "banking"),
        user=os.getenv("SQLSERVER_USER", "sa"),
        password=os.getenv("SQLSERVER_PASSWORD", "Banking@123"),
    )


def enable_cdc():
    conn = get_conn()
    conn.autocommit(True)
    cur = conn.cursor()

    # Enable CDC at database level
    logger.info("Enabling CDC on database 'banking'...")
    cur.execute("EXEC sys.sp_cdc_enable_db")
    logger.success("Database-level CDC enabled")

    # Enable CDC on each table
    for table in CDC_TABLES:
        logger.info(f"Enabling CDC on table: dbo.{table}...")
        cur.execute(f"""
            EXEC sys.sp_cdc_enable_table
                @source_schema = N'dbo',
                @source_name   = N'{table}',
                @role_name     = NULL,
                @supports_net_changes = 1
        """)
        logger.success(f"  ✓ CDC enabled on dbo.{table}")

    # Verify
    cur.execute("""
        SELECT name, is_cdc_enabled
        FROM sys.databases
        WHERE name = 'banking'
    """)
    row = cur.fetchone()
    logger.info(f"Database CDC status: {'enabled' if row[1] else 'DISABLED'}")

    cur.execute("""
        SELECT OBJECT_NAME(object_id) as table_name, is_tracked_by_cdc
        FROM sys.tables
        WHERE is_tracked_by_cdc = 1
    """)
    tracked = cur.fetchall()
    logger.success(f"Tables tracked by CDC: {[r[0] for r in tracked]}")

    conn.close()


if __name__ == "__main__":
    enable_cdc()
