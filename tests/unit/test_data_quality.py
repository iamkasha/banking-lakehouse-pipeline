"""
Unit tests for data quality validation — banking pipeline.
"""
import pandas as pd
import pytest
from data_quality.validate import (
    validate_transactions,
    validate_accounts,
    validate_customers,
)


class TestTransactionValidation:

    def _make_txn(self, **overrides):
        base = {
            "transaction_id":   "t1",
            "account_id":       "a1",
            "transaction_type": "payment",
            "amount":           100.0,
            "currency":         "USD",
            "status":           "completed",
            "is_flagged":       0,
        }
        base.update(overrides)
        return pd.DataFrame([base])

    def test_valid_transaction_passes_all_checks(self):
        results = validate_transactions(self._make_txn())
        failed = [r for r in results if not r.passed]
        assert failed == [], f"Unexpected failures: {[r.name for r in failed]}"

    def test_empty_dataframe_fails_not_empty(self):
        results = validate_transactions(pd.DataFrame())
        check = next(r for r in results if "not_empty" in r.name)
        assert not check.passed

    def test_duplicate_transaction_ids_fail(self):
        df = pd.DataFrame([
            {"transaction_id": "t1", "account_id": "a1", "transaction_type": "payment",
             "amount": 100.0, "currency": "USD", "status": "completed", "is_flagged": 0},
            {"transaction_id": "t1", "account_id": "a2", "transaction_type": "deposit",
             "amount": 200.0, "currency": "USD", "status": "completed", "is_flagged": 0},
        ])
        results = validate_transactions(df)
        check = next(r for r in results if "unique" in r.name)
        assert not check.passed

    def test_zero_amount_fails(self):
        results = validate_transactions(self._make_txn(amount=0.0))
        check = next((r for r in results if "positive" in r.name), None)
        if check:
            assert not check.passed

    def test_invalid_status_fails(self):
        results = validate_transactions(self._make_txn(status="INVALID"))
        check = next(r for r in results if "status" in r.name)
        assert not check.passed

    def test_invalid_transaction_type_fails(self):
        results = validate_transactions(self._make_txn(transaction_type="WIRE"))
        check = next(r for r in results if "type" in r.name)
        assert not check.passed


class TestAccountValidation:

    def _make_acct(self, **overrides):
        base = {
            "account_id":   "a1",
            "account_type": "checking",
            "balance":      1000.0,
            "status":       "active",
        }
        base.update(overrides)
        return pd.DataFrame([base])

    def test_valid_account_passes(self):
        results = validate_accounts(self._make_acct())
        failed = [r for r in results if not r.passed]
        assert failed == []

    def test_negative_balance_fails(self):
        results = validate_accounts(self._make_acct(balance=-50.0))
        check = next(r for r in results if "balance" in r.name)
        assert not check.passed

    def test_invalid_account_type_fails(self):
        results = validate_accounts(self._make_acct(account_type="INVESTMENT"))
        check = next(r for r in results if "type" in r.name)
        assert not check.passed

    def test_invalid_status_fails(self):
        results = validate_accounts(self._make_acct(status="SUSPENDED"))
        check = next(r for r in results if "status" in r.name)
        assert not check.passed


class TestCustomerValidation:

    def _make_customer(self, **overrides):
        base = {
            "customer_id": "c1",
            "email":       "test@bank.com",
            "kyc_status":  "verified",
        }
        base.update(overrides)
        return pd.DataFrame([base])

    def test_valid_customer_passes(self):
        results = validate_customers(self._make_customer())
        failed = [r for r in results if not r.passed]
        assert failed == []

    def test_duplicate_customer_ids_fail(self):
        df = pd.DataFrame([
            {"customer_id": "c1", "email": "a@bank.com", "kyc_status": "verified"},
            {"customer_id": "c1", "email": "b@bank.com", "kyc_status": "verified"},
        ])
        results = validate_customers(df)
        check = next(r for r in results if "id_unique" in r.name)
        assert not check.passed

    def test_duplicate_emails_fail(self):
        df = pd.DataFrame([
            {"customer_id": "c1", "email": "same@bank.com", "kyc_status": "verified"},
            {"customer_id": "c2", "email": "same@bank.com", "kyc_status": "verified"},
        ])
        results = validate_customers(df)
        check = next(r for r in results if "email" in r.name)
        assert not check.passed

    def test_invalid_kyc_status_fails(self):
        results = validate_customers(self._make_customer(kyc_status="APPROVED"))
        check = next(r for r in results if "kyc" in r.name)
        assert not check.passed
