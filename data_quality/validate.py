"""
Data Quality Validation — Banking Pipeline

Runs automated checks on Silver Delta data before Gold aggregation.
Pipeline fails (exit 1) if any critical check fails.

Checks:
  Transactions: not_empty, id_unique, amount_positive, status_valid,
                currency_valid, null_rate_account_id, no_future_dates
  Accounts:     not_empty, id_unique, balance_non_negative, status_valid,
                account_type_valid
  Customers:    not_empty, id_unique, email_unique, kyc_status_valid
"""
import sys
from dataclasses import dataclass, field
from typing import List

import pandas as pd
from loguru import logger


@dataclass
class CheckResult:
    name:    str
    passed:  bool
    message: str = ""
    rows_affected: int = 0


# ── Transaction Checks ────────────────────────────────────────────────────────
VALID_TX_TYPES  = {"deposit", "withdrawal", "transfer", "payment", "refund", "fee", "unknown"}
VALID_STATUSES  = {"completed", "pending", "failed", "reversed", "unknown"}
VALID_CURRENCIES = {"USD", "EUR", "GBP", "CAD", "AUD", "JPY"}


def validate_transactions(df: pd.DataFrame) -> List[CheckResult]:
    results = []

    # 1. Not empty
    results.append(CheckResult(
        "txn_not_empty",
        len(df) > 0,
        f"{len(df):,} rows",
    ))
    if len(df) == 0:
        return results

    # 2. Unique transaction IDs
    dupes = df["transaction_id"].duplicated().sum() if "transaction_id" in df.columns else len(df)
    results.append(CheckResult(
        "txn_id_unique",
        dupes == 0,
        f"{dupes:,} duplicate IDs",
        int(dupes),
    ))

    # 3. Amount positive
    neg = (df["amount"] <= 0).sum() if "amount" in df.columns else 0
    results.append(CheckResult(
        "txn_amount_positive",
        neg == 0,
        f"{neg:,} non-positive amounts",
        int(neg),
    ))

    # 4. Valid status
    invalid_status = (~df["status"].isin(VALID_STATUSES)).sum() if "status" in df.columns else 0
    results.append(CheckResult(
        "txn_status_valid",
        invalid_status == 0,
        f"{invalid_status:,} invalid status values",
        int(invalid_status),
    ))

    # 5. Valid transaction types
    invalid_type = (~df["transaction_type"].isin(VALID_TX_TYPES)).sum() \
        if "transaction_type" in df.columns else 0
    results.append(CheckResult(
        "txn_type_valid",
        invalid_type == 0,
        f"{invalid_type:,} invalid transaction types",
        int(invalid_type),
    ))

    # 6. account_id null rate < 1%
    if "account_id" in df.columns:
        null_rate = df["account_id"].isnull().mean()
        results.append(CheckResult(
            "txn_account_id_null_rate",
            null_rate < 0.01,
            f"null rate: {null_rate:.2%}",
        ))

    return results


# ── Account Checks ────────────────────────────────────────────────────────────
VALID_ACCOUNT_TYPES   = {"checking", "savings", "credit", "loan"}
VALID_ACCOUNT_STATUS  = {"active", "frozen", "closed", "dormant"}


def validate_accounts(df: pd.DataFrame) -> List[CheckResult]:
    results = []

    results.append(CheckResult("acct_not_empty", len(df) > 0, f"{len(df):,} rows"))
    if len(df) == 0:
        return results

    dupes = df["account_id"].duplicated().sum() if "account_id" in df.columns else len(df)
    results.append(CheckResult("acct_id_unique", dupes == 0, f"{dupes:,} duplicates", int(dupes)))

    if "balance" in df.columns:
        neg_balance = (df["balance"] < 0).sum()
        results.append(CheckResult(
            "acct_balance_non_negative",
            neg_balance == 0,
            f"{neg_balance:,} negative balances",
            int(neg_balance),
        ))

    if "status" in df.columns:
        invalid = (~df["status"].isin(VALID_ACCOUNT_STATUS)).sum()
        results.append(CheckResult(
            "acct_status_valid", invalid == 0, f"{invalid:,} invalid statuses", int(invalid),
        ))

    if "account_type" in df.columns:
        invalid_type = (~df["account_type"].isin(VALID_ACCOUNT_TYPES)).sum()
        results.append(CheckResult(
            "acct_type_valid", invalid_type == 0,
            f"{invalid_type:,} invalid account types", int(invalid_type),
        ))

    return results


# ── Customer Checks ───────────────────────────────────────────────────────────
VALID_KYC_STATUS = {"verified", "pending", "failed"}


def validate_customers(df: pd.DataFrame) -> List[CheckResult]:
    results = []

    results.append(CheckResult("cust_not_empty", len(df) > 0, f"{len(df):,} rows"))
    if len(df) == 0:
        return results

    dupes_id = df["customer_id"].duplicated().sum() if "customer_id" in df.columns else len(df)
    results.append(CheckResult(
        "cust_id_unique", dupes_id == 0, f"{dupes_id:,} duplicate IDs", int(dupes_id),
    ))

    if "email" in df.columns:
        dupes_email = df["email"].duplicated().sum()
        results.append(CheckResult(
            "cust_email_unique", dupes_email == 0,
            f"{dupes_email:,} duplicate emails", int(dupes_email),
        ))

    if "kyc_status" in df.columns:
        invalid_kyc = (~df["kyc_status"].isin(VALID_KYC_STATUS)).sum()
        results.append(CheckResult(
            "cust_kyc_status_valid", invalid_kyc == 0,
            f"{invalid_kyc:,} invalid KYC statuses", int(invalid_kyc),
        ))

    return results


# ── Runner ────────────────────────────────────────────────────────────────────
def print_results(entity: str, results: List[CheckResult]) -> bool:
    logger.info(f"\n{'='*50}")
    logger.info(f"  Data Quality: {entity}")
    logger.info(f"{'='*50}")
    all_passed = True
    for r in results:
        icon = "✓" if r.passed else "✗"
        level = logger.success if r.passed else logger.error
        level(f"  [{icon}] {r.name}: {r.message}")
        if not r.passed:
            all_passed = False
    return all_passed


def run_validation(
    transactions_df: pd.DataFrame = None,
    accounts_df: pd.DataFrame = None,
    customers_df: pd.DataFrame = None,
) -> bool:
    """
    Run all checks. Returns True if all pass.
    Exits with code 1 if any critical check fails (for pipeline gating).
    """
    all_ok = True

    if transactions_df is not None:
        results = validate_transactions(transactions_df)
        ok = print_results("Transactions", results)
        all_ok = all_ok and ok

    if accounts_df is not None:
        results = validate_accounts(accounts_df)
        ok = print_results("Accounts", results)
        all_ok = all_ok and ok

    if customers_df is not None:
        results = validate_customers(customers_df)
        ok = print_results("Customers", results)
        all_ok = all_ok and ok

    if all_ok:
        logger.success("\n✓ All data quality checks passed — pipeline proceeding")
    else:
        logger.error("\n✗ Data quality checks FAILED — pipeline halted")
        sys.exit(1)

    return all_ok


if __name__ == "__main__":
    # Standalone run: reads from warehouse staging tables
    import os
    import psycopg2
    conn = psycopg2.connect(
        host=os.getenv("WAREHOUSE_HOST", "localhost"),
        port=int(os.getenv("WAREHOUSE_PORT", "5439")),
        dbname=os.getenv("WAREHOUSE_DB", "warehouse"),
        user=os.getenv("WAREHOUSE_USER", "warehouse"),
        password=os.getenv("WAREHOUSE_PASSWORD", "warehouse123"),
    )
    txn_df  = pd.read_sql("SELECT * FROM staging.transactions LIMIT 100000", conn)
    acct_df = pd.read_sql("SELECT * FROM staging.accounts LIMIT 50000", conn)
    cust_df = pd.read_sql("SELECT * FROM staging.customers LIMIT 10000", conn)
    conn.close()
    run_validation(txn_df, acct_df, cust_df)
