"""
Seed SQL Server with realistic banking data.
Generates: 5,000 customers | 8,000 accounts | 100,000 transactions | 500 merchants
"""
import os
import random
import uuid
from datetime import date, datetime, timedelta
from decimal import Decimal

import pymssql
from dotenv import load_dotenv
from faker import Faker
from loguru import logger

load_dotenv()
fake = Faker()
random.seed(42)

# ── Connection ────────────────────────────────────────────────────────────────
def get_conn():
    return pymssql.connect(
        server=os.getenv("SQLSERVER_HOST", "localhost"),
        port=int(os.getenv("SQLSERVER_PORT", "1433")),
        database=os.getenv("SQLSERVER_DB", "banking"),
        user=os.getenv("SQLSERVER_USER", "sa"),
        password=os.getenv("SQLSERVER_PASSWORD", "Banking@123"),
    )


# ── Constants ─────────────────────────────────────────────────────────────────
MERCHANT_CATEGORIES = [
    "groceries", "fuel", "dining", "entertainment", "healthcare",
    "utilities", "travel", "retail", "education", "insurance",
]
ACCOUNT_TYPES    = ["checking", "savings", "credit", "loan"]
TRANSACTION_TYPES = ["deposit", "withdrawal", "transfer", "payment", "refund", "fee"]
CHANNELS         = ["online", "atm", "branch", "mobile", "pos"]
STATUSES         = ["completed", "completed", "completed", "pending", "failed"]  # weighted


# ── Helpers ───────────────────────────────────────────────────────────────────
def rand_date(start: date, end: date) -> date:
    return start + timedelta(days=random.randint(0, (end - start).days))


def rand_datetime(start: date, end: date) -> datetime:
    d = rand_date(start, end)
    return datetime(d.year, d.month, d.day,
                    random.randint(0, 23), random.randint(0, 59))


# ── Seeders ───────────────────────────────────────────────────────────────────
def seed_merchants(cur, n=500) -> list:
    logger.info(f"Seeding {n} merchants...")
    merchants = []
    for _ in range(n):
        mid = str(uuid.uuid4())
        merchants.append(mid)
        cur.execute("""
            INSERT INTO dbo.merchants
                (merchant_id, name, category, city, country)
            VALUES (%s, %s, %s, %s, %s)
        """, (mid, fake.company(), random.choice(MERCHANT_CATEGORIES),
              fake.city(), "USA"))
    return merchants


def seed_customers(cur, n=5000) -> list:
    logger.info(f"Seeding {n} customers...")
    customers = []
    for _ in range(n):
        cid = str(uuid.uuid4())
        customers.append(cid)
        dob = rand_date(date(1955, 1, 1), date(2000, 12, 31))
        cur.execute("""
            INSERT INTO dbo.customers
                (customer_id, first_name, last_name, email, phone,
                 date_of_birth, address, city, state, country,
                 kyc_status, risk_rating)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, (cid, fake.first_name(), fake.last_name(),
              fake.unique.email(), fake.phone_number(),
              dob, fake.street_address(), fake.city(),
              fake.state_abbr(), "USA",
              random.choices(["verified", "pending", "failed"], weights=[85, 10, 5])[0],
              random.choices(["low", "medium", "high"], weights=[70, 20, 10])[0]))
    return customers


def seed_accounts(cur, customers: list, n=8000) -> list:
    logger.info(f"Seeding {n} accounts...")
    accounts = []
    for _ in range(n):
        aid = str(uuid.uuid4())
        acct_type = random.choice(ACCOUNT_TYPES)
        balance = round(random.uniform(100, 50000), 2)
        credit_limit = round(random.uniform(1000, 25000), 2) if acct_type == "credit" else None
        opened = rand_date(date(2015, 1, 1), date(2023, 12, 31))
        status = random.choices(
            ["active", "frozen", "closed", "dormant"],
            weights=[80, 5, 10, 5])[0]
        accounts.append((aid, acct_type, balance))
        cur.execute("""
            INSERT INTO dbo.accounts
                (account_id, customer_id, account_number, account_type,
                 balance, credit_limit, currency, status, opened_date, branch_code)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, (aid, random.choice(customers),
              fake.numerify("##########"),
              acct_type, balance, credit_limit,
              "USD", status, opened,
              fake.numerify("BR###")))
    return accounts


def seed_transactions(cur, accounts: list, merchants: list, n=100000):
    logger.info(f"Seeding {n} transactions (this may take a minute)...")
    batch = []
    for i in range(n):
        tid = str(uuid.uuid4())
        acct_id, acct_type, _ = random.choice(accounts)
        tx_type = random.choice(TRANSACTION_TYPES)
        amount = round(random.uniform(1, 5000), 2)
        channel = random.choice(CHANNELS)
        merchant_id = random.choice(merchants) if tx_type in ("payment", "refund") else None
        merchant_name = fake.company() if merchant_id else None
        merchant_cat = random.choice(MERCHANT_CATEGORIES) if merchant_id else None
        status = random.choice(STATUSES)
        is_flagged = 1 if (amount > 4500 and random.random() < 0.05) else 0
        created = rand_datetime(date(2023, 1, 1), date(2024, 12, 31))
        balance_after = round(random.uniform(0, 60000), 2)

        batch.append((
            tid, acct_id, tx_type, amount, "USD", balance_after,
            merchant_id, merchant_name, merchant_cat,
            channel, fake.bothify("REF-????-####"),
            None, fake.sentence(nb_words=6),
            status, is_flagged, created,
        ))

        if len(batch) == 1000:
            cur.executemany("""
                INSERT INTO dbo.transactions
                    (transaction_id, account_id, transaction_type, amount, currency,
                     balance_after, merchant_id, merchant_name, merchant_category,
                     channel, reference_number, counterpart_account, description,
                     status, is_flagged, created_at)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
            """, batch)
            batch = []
            logger.info(f"  {i+1:,}/{n:,} transactions inserted")

    if batch:
        cur.executemany("""
            INSERT INTO dbo.transactions
                (transaction_id, account_id, transaction_type, amount, currency,
                 balance_after, merchant_id, merchant_name, merchant_category,
                 channel, reference_number, counterpart_account, description,
                 status, is_flagged, created_at)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
        """, batch)


# ── Initialise DB + schema ────────────────────────────────────────────────────
def init_database():
    """Create banking database and schema if not exists."""
    conn = pymssql.connect(
        server=os.getenv("SQLSERVER_HOST", "localhost"),
        port=int(os.getenv("SQLSERVER_PORT", "1433")),
        user=os.getenv("SQLSERVER_USER", "sa"),
        password=os.getenv("SQLSERVER_PASSWORD", "Banking@123"),
    )
    conn.autocommit(True)
    cur = conn.cursor()
    cur.execute("IF NOT EXISTS (SELECT name FROM sys.databases WHERE name='banking') CREATE DATABASE banking")
    conn.close()
    logger.info("Database 'banking' ready")

    # Run schema
    with open("scripts/source_schema.sql") as f:
        schema_sql = f.read()
    conn = get_conn()
    conn.autocommit(True)
    cur = conn.cursor()
    for stmt in schema_sql.split("GO"):
        stmt = stmt.strip()
        if stmt:
            try:
                cur.execute(stmt)
            except Exception:
                pass  # table already exists
    conn.close()
    logger.info("Schema applied")


def main():
    logger.info("Initialising SQL Server database...")
    init_database()

    conn = get_conn()
    conn.autocommit(False)
    cur = conn.cursor()

    merchants = seed_merchants(cur, 500)
    customers = seed_customers(cur, 5000)
    accounts  = seed_accounts(cur, customers, 8000)
    conn.commit()

    seed_transactions(cur, accounts, merchants, 100000)
    conn.commit()
    conn.close()

    logger.success("Seeding complete!")
    logger.success("  Merchants   : 500")
    logger.success("  Customers   : 5,000")
    logger.success("  Accounts    : 8,000")
    logger.success("  Transactions: 100,000")


if __name__ == "__main__":
    main()
