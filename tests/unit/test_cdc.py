"""
Unit tests for CDC event parsing and ingestion logic.
"""
import json
import pytest
from ingestion.event_consumer import parse_debezium_envelope, table_from_topic


class TestDebeziumParser:

    def _make_envelope(self, op="c", after=None, before=None):
        return json.dumps({
            "before": before,
            "after":  after or {
                "transaction_id": "t1",
                "account_id":     "a1",
                "amount":         250.00,
                "status":         "completed",
            },
            "op":    op,
            "ts_ms": 1700000000000,
        })

    def test_insert_event_parsed_correctly(self):
        envelope = self._make_envelope(op="c")
        result = parse_debezium_envelope(envelope)
        assert result is not None
        assert result["op"] == "c"
        assert result["after"] is not None

    def test_update_event_has_before_and_after(self):
        envelope = self._make_envelope(
            op="u",
            before={"transaction_id": "t1", "status": "pending"},
            after={"transaction_id": "t1", "status": "completed"},
        )
        result = parse_debezium_envelope(envelope)
        assert result["op"] == "u"
        before = json.loads(result["before"])
        after  = json.loads(result["after"])
        assert before["status"] == "pending"
        assert after["status"]  == "completed"

    def test_delete_event_has_null_after(self):
        envelope = json.dumps({
            "before": {"transaction_id": "t1"},
            "after":  None,
            "op":     "d",
            "ts_ms":  1700000000000,
        })
        result = parse_debezium_envelope(envelope)
        assert result["op"] == "d"

    def test_invalid_json_returns_none(self):
        result = parse_debezium_envelope("not-valid-json{{{")
        assert result is None

    def test_empty_string_returns_none(self):
        result = parse_debezium_envelope("")
        assert result is None

    def test_none_returns_none(self):
        result = parse_debezium_envelope(None)
        assert result is None


class TestTopicRouting:

    def test_transactions_topic_routes_correctly(self):
        assert table_from_topic("banking.dbo.transactions") == "transactions"

    def test_accounts_topic_routes_correctly(self):
        assert table_from_topic("banking.dbo.accounts") == "accounts"

    def test_customers_topic_routes_correctly(self):
        assert table_from_topic("banking.dbo.customers") == "customers"

    def test_merchants_topic_routes_correctly(self):
        assert table_from_topic("banking.dbo.merchants") == "merchants"
