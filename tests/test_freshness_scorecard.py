"""Unit tests for the per-store integration scorecard in the freshness report.

The DB-integration counterpart lives in test_db_freshness_scorecard_integration.py
and exercises the same fields against a real PostgreSQL schema. These tests pin
the row-to-model mapping (including defaults for stores/runs without scorecard
data) without needing a database.
"""

from datetime import UTC, datetime
from typing import Any

from psycopg.pq import TransactionStatus

from basketdiff.db.queries import get_freshness_report
from basketdiff.db.read_models import StoreFreshness

CHECKED_AT = datetime(2026, 1, 3, 9, 0, tzinfo=UTC)
CLEAN_AT = datetime(2026, 1, 3, 8, 0, tzinfo=UTC)
STARTED_AT = datetime(2026, 1, 3, 7, 55, tzinfo=UTC)


class _FakeCursor:
    def __init__(self, rows: list[tuple[Any, ...]]) -> None:
        self._rows = rows

    def fetchall(self) -> list[tuple[Any, ...]]:
        return self._rows


class _FakeConnection:
    """Minimal stand-in exposing only what get_freshness_report touches."""

    class info:  # noqa: N801 - mirrors psycopg connection attribute
        transaction_status = TransactionStatus.IDLE

    def __init__(self, rows: list[tuple[Any, ...]]) -> None:
        self._rows = rows
        self.sql: str | None = None

    def execute(self, sql: str) -> _FakeCursor:
        self.sql = sql
        return _FakeCursor(self._rows)


def test_freshness_report_maps_scorecard_fields_per_store() -> None:
    connection = _FakeConnection(
        [
            # store, last_clean_sync, latest_run_id, latest_run_status,
            # latest_run_started_at, accepted, rejected, quarantine_reasons, schema_gaps
            ("store-a", CLEAN_AT, "run-a", "COMPLETED", STARTED_AT, 42, 3, [], 2),
            (
                "store-b",
                None,
                "run-b",
                "QUARANTINED",
                STARTED_AT,
                10,
                1,
                ["vanished_skus", "zero_price_offers"],
                0,
            ),
            ("store-c", None, "run-c", "RUNNING", STARTED_AT, 0, 0, [], 5),
        ]
    )

    report = get_freshness_report(connection, sla_seconds=3600, checked_at=CHECKED_AT)  # type: ignore[arg-type]

    assert connection.sql is not None and "sync_runs" in connection.sql
    assert report.healthy is False
    store_a, store_b, store_c = report.stores

    assert store_a.latest_run_id == "run-a"
    assert store_a.latest_run_status == "COMPLETED"
    assert store_a.latest_run_started_at == STARTED_AT
    assert store_a.accepted_count == 42
    assert store_a.rejected_count == 3
    assert store_a.last_quarantine_reason is None
    assert store_a.last_quarantine_reasons == ()
    assert store_a.schema_gap_count == 2

    # Singular field carries the primary (first) reason; the tuple keeps every code.
    assert store_b.latest_run_status == "QUARANTINED"
    assert store_b.accepted_count == 10
    assert store_b.rejected_count == 1
    assert store_b.last_quarantine_reason == "vanished_skus"
    assert store_b.last_quarantine_reasons == ("vanished_skus", "zero_price_offers")
    assert store_b.schema_gap_count == 0

    assert store_c.latest_run_status == "RUNNING"
    assert store_c.accepted_count == 0
    assert store_c.rejected_count == 0
    assert store_c.schema_gap_count == 5


def test_store_freshness_scorecard_fields_have_safe_defaults() -> None:
    """Existing constructions without scorecard data must keep working."""
    store = StoreFreshness(store="store-x", last_clean_sync=None, age_seconds=None, stale=True)

    assert store.latest_run_id is None
    assert store.latest_run_status is None
    assert store.latest_run_started_at is None
    assert store.accepted_count == 0
    assert store.rejected_count == 0
    assert store.last_quarantine_reason is None
    assert store.last_quarantine_reasons == ()
    assert store.schema_gap_count == 0
