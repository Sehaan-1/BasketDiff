"""DB integration tests for the partner schema-change report."""

import os
from collections.abc import Iterator
from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql

from basketdiff.db import apply_migrations
from basketdiff.db.queries import get_schema_change_report

DATABASE_URL = os.environ.get("DATABASE_URL")
pytestmark = pytest.mark.skipif(not DATABASE_URL, reason="DATABASE_URL is not configured")

GENERATED_AT = datetime(2026, 2, 3, 9, 0, tzinfo=UTC)
OLD = datetime(2026, 1, 1, 9, 0, tzinfo=UTC)
NEW = datetime(2026, 2, 1, 9, 0, tzinfo=UTC)
NEWER = datetime(2026, 2, 2, 9, 0, tzinfo=UTC)


@pytest.fixture
def database() -> Iterator[psycopg.Connection[tuple[Any, ...]]]:
    if not DATABASE_URL:
        pytest.skip("DATABASE_URL is not configured")
    schema = f"basketdiff_schema_report_{uuid4().hex}"
    with psycopg.connect(DATABASE_URL, connect_timeout=5, autocommit=True) as connection:
        connection.execute("CREATE EXTENSION IF NOT EXISTS pg_trgm WITH SCHEMA public")
        connection.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        connection.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(schema)))
        apply_migrations(connection)
        yield connection
        connection.execute("SET search_path TO public")
        connection.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))


def _insert_gap(connection, *, store, field_path, inferred_type, sample, seen, seen_at) -> None:
    connection.execute(
        """
        INSERT INTO schema_gaps (store, field_path, inferred_type, sample_value, seen_count,
                                 first_seen_at, last_seen_at)
        VALUES (%s, %s, %s, %s::jsonb, %s, %s, %s)
        """,
        (store, field_path, inferred_type, sample, seen, seen_at, seen_at),
    )


def test_schema_change_report_groups_new_fields_by_store(
    database: psycopg.Connection[tuple[Any, ...]],
) -> None:
    _insert_gap(
        database,
        store="store-a",
        field_path="attributes.old",
        inferred_type="string",
        sample='"x"',
        seen=9,
        seen_at=OLD,
    )
    _insert_gap(
        database,
        store="store-a",
        field_path="attributes.loyalty_price",
        inferred_type="number",
        sample="1.25",
        seen=5,
        seen_at=NEW,
    )
    _insert_gap(
        database,
        store="store-b",
        field_path="nutrition[].score",
        inferred_type="integer",
        sample="42",
        seen=2,
        seen_at=NEWER,
    )

    report = get_schema_change_report(database, since=NEW, generated_at=GENERATED_AT)

    assert report.generated_at == GENERATED_AT
    assert report.since == NEW
    assert (report.total_fields, report.total_stores, report.total_seen_count) == (2, 2, 7)
    assert report.truncated is False
    assert [partner.store for partner in report.partners] == ["store-a", "store-b"]
    store_a, store_b = report.partners
    assert store_a.field_count == 1 and store_a.total_seen_count == 5
    assert store_a.fields[0].field_path == "attributes.loyalty_price"
    assert store_a.fields[0].inferred_type == "number"
    assert store_a.fields[0].sample_value == 1.25
    assert store_a.fields[0].first_seen_at == NEW
    assert store_b.fields[0].field_path == "nutrition[].score"
    assert store_b.fields[0].sample_value == 42


def test_schema_change_report_filters_store_and_flags_truncation(
    database: psycopg.Connection[tuple[Any, ...]],
) -> None:
    _insert_gap(
        database,
        store="store-a",
        field_path="a",
        inferred_type="string",
        sample='"x"',
        seen=3,
        seen_at=NEW,
    )
    _insert_gap(
        database,
        store="store-a",
        field_path="b",
        inferred_type="boolean",
        sample="true",
        seen=4,
        seen_at=NEWER,
    )
    _insert_gap(
        database,
        store="store-b",
        field_path="c",
        inferred_type="null",
        sample="null",
        seen=1,
        seen_at=NEWER,
    )

    report = get_schema_change_report(database, store="store-a", limit=1, generated_at=GENERATED_AT)

    assert (report.total_fields, report.total_stores, report.total_seen_count) == (2, 1, 7)
    assert report.truncated is True
    assert len(report.partners) == 1
    # Newest first-seen field wins the single slot.
    assert report.partners[0].fields[0].field_path == "b"
    assert report.partners[0].fields[0].sample_value is True


def test_schema_change_report_rejects_bad_limit(
    database: psycopg.Connection[tuple[Any, ...]],
) -> None:
    with pytest.raises(ValueError, match="limit must be between 1 and 500"):
        get_schema_change_report(database, limit=0)
