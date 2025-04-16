"""DB integration tests for the per-store scorecard in the freshness report."""

import os
from collections.abc import Iterator
from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg import sql
from psycopg.types.json import Jsonb

from basketdiff.db import apply_migrations
from basketdiff.db.queries import get_freshness_report

DATABASE_URL = os.environ.get("DATABASE_URL")
pytestmark = pytest.mark.skipif(not DATABASE_URL, reason="DATABASE_URL is not configured")

CHECKED_AT = datetime(2026, 1, 3, 9, 0, tzinfo=UTC)
CLEAN_AT = datetime(2026, 1, 3, 8, 0, tzinfo=UTC)


@pytest.fixture
def database() -> Iterator[psycopg.Connection[tuple[Any, ...]]]:
    if not DATABASE_URL:
        pytest.skip("DATABASE_URL is not configured")
    schema = f"basketdiff_freshness_scorecard_{uuid4().hex}"
    with psycopg.connect(DATABASE_URL, connect_timeout=5, autocommit=True) as connection:
        connection.execute("CREATE EXTENSION IF NOT EXISTS pg_trgm WITH SCHEMA public")
        connection.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        connection.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(schema)))
        apply_migrations(connection)
        yield connection
        connection.execute("SET search_path TO public")
        connection.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))


def _metrics(incoming: int) -> Jsonb:
    return Jsonb(
        {
            "prior_sku_count": incoming,
            "incoming_sku_count": incoming,
            "vanished_sku_count": 0,
            "zero_price_count": 0,
            "comparable_price_count": 0,
            "price_spike_count": 0,
            "vanished_pct": "0",
            "zero_price_pct": "0",
            "price_spike_pct": "0",
        }
    )


def _insert_run(
    connection: psycopg.Connection[tuple[Any, ...]],
    *,
    store: str,
    status: str,
    completed_at: datetime | None = None,
    incoming: int | None = None,
    applied: tuple[int, int, int] = (0, 0, 0),
    reasons: tuple[str, ...] = (),
) -> UUID:
    run_id = uuid4()
    connection.execute(
        """
        INSERT INTO sync_runs (
            id, store, status, completed_at, quarantined_at,
            new_offer_count, changed_offer_count, unchanged_offer_count,
            quality_metrics, quarantine_reasons
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """,
        (
            run_id,
            store,
            status,
            completed_at,
            CLEAN_AT if status == "QUARANTINED" else None,
            applied[0],
            applied[1],
            applied[2],
            _metrics(incoming) if incoming is not None else Jsonb({}),
            list(reasons),
        ),
    )
    return run_id


def _insert_dlq(
    connection: psycopg.Connection[tuple[Any, ...]], run_id: UUID, store: str, count: int
) -> None:
    for index in range(count):
        connection.execute(
            """
            INSERT INTO dlq_items (sync_run_id, store, sku, raw_payload, error_code, error_message)
            VALUES (%s, %s, %s, '{}'::jsonb, 'invalid_row', 'bad row')
            """,
            (run_id, store, f"sku-{index}"),
        )


def _insert_schema_gap(
    connection: psycopg.Connection[tuple[Any, ...]], store: str, field_path: str
) -> None:
    connection.execute(
        """
        INSERT INTO schema_gaps (store, field_path, inferred_type, sample_value)
        VALUES (%s, %s, 'string', '"x"'::jsonb)
        """,
        (store, field_path),
    )


def test_freshness_scorecard_reports_latest_run_per_store(
    database: psycopg.Connection[tuple[Any, ...]],
) -> None:
    clean_run = _insert_run(
        database,
        store="store-a",
        status="COMPLETED",
        completed_at=CLEAN_AT,
        incoming=10,
        applied=(8, 1, 1),
    )
    _insert_dlq(database, clean_run, "store-a", 2)
    quarantined_run = _insert_run(
        database,
        store="store-a",
        status="QUARANTINED",
        incoming=6,
        reasons=("vanished_skus", "zero_price_offers"),
    )
    _insert_dlq(database, quarantined_run, "store-a", 1)
    failed_run = _insert_run(
        database, store="store-b", status="FAILED", completed_at=CLEAN_AT, applied=(2, 0, 0)
    )
    _insert_run(database, store="store-c", status="RUNNING")
    for field_path in ("attributes.a", "attributes.b", "attributes.c"):
        _insert_schema_gap(database, "store-a", field_path)
    _insert_schema_gap(database, "store-b", "attributes.x")
    _insert_dlq(database, failed_run, "store-b", 0)

    report = get_freshness_report(database, sla_seconds=3600, checked_at=CHECKED_AT)

    by_store = {store.store: store for store in report.stores}
    assert set(by_store) == {"store-a", "store-b", "store-c"}

    store_a = by_store["store-a"]
    assert store_a.stale is False
    assert store_a.last_clean_sync == CLEAN_AT
    assert store_a.latest_run_id == str(quarantined_run)
    assert store_a.latest_run_status == "QUARANTINED"
    assert store_a.latest_run_started_at is not None
    # Latest run's staged count wins over the earlier clean run and over
    # the applied-offer counters (zero while quarantined).
    assert store_a.accepted_count == 6
    assert store_a.rejected_count == 1
    assert store_a.last_quarantine_reason == "vanished_skus"
    assert store_a.last_quarantine_reasons == ("vanished_skus", "zero_price_offers")
    assert store_a.schema_gap_count == 3

    store_b = by_store["store-b"]
    assert store_b.stale is True
    assert store_b.latest_run_status == "FAILED"
    # No quality metrics recorded: fall back to applied offer counts.
    assert store_b.accepted_count == 2
    assert store_b.rejected_count == 0
    assert store_b.last_quarantine_reason is None
    assert store_b.last_quarantine_reasons == ()
    assert store_b.schema_gap_count == 1

    store_c = by_store["store-c"]
    assert store_c.stale is True
    assert store_c.latest_run_status == "RUNNING"
    assert store_c.accepted_count == 0
    assert store_c.rejected_count == 0
    assert store_c.schema_gap_count == 0
