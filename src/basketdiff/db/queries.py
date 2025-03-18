"""Bounded read queries used by FastAPI and operator reports."""

import os
from datetime import UTC, datetime
from typing import Any

from psycopg import Connection
from psycopg.pq import TransactionStatus

from basketdiff.db.read_models import (
    FreshnessReport,
    OfferHistoryRecord,
    SchemaGapItem,
    SchemaGapPage,
    StoreFreshness,
)

DEFAULT_FRESHNESS_SLA_SECONDS = int(os.environ.get("BASKETDIFF_FRESHNESS_SLA_SECONDS", "86400"))
if DEFAULT_FRESHNESS_SLA_SECONDS < 1:
    raise ValueError("BASKETDIFF_FRESHNESS_SLA_SECONDS must be a positive integer")


def get_product_history(
    connection: Connection[tuple[Any, ...]],
    product_id: str,
    *,
    limit: int = 100,
    offset: int = 0,
) -> tuple[OfferHistoryRecord, ...] | None:
    """Return a page of history, or ``None`` if the canonical product does not exist."""
    _require_idle(connection)
    _validate_page(limit, offset)
    product = connection.execute(
        "SELECT 1 FROM canonical_products WHERE product_id = %s",
        (product_id,),
    ).fetchone()
    if product is None:
        return None
    rows = connection.execute(
        """
        SELECT offer_version_id, sync_run_id::text, store, sku, product_id, title,
               price, base_qty, base_unit, pack_count, in_stock, source_updated_at,
               valid_from, valid_to, is_current
        FROM store_offers_scd2
        WHERE product_id = %s
        ORDER BY valid_from DESC, offer_version_id DESC
        LIMIT %s OFFSET %s
        """,
        (product_id, limit, offset),
    ).fetchall()
    return tuple(
        OfferHistoryRecord.model_validate(
            dict(
                zip(
                    (
                        "offer_version_id",
                        "sync_run_id",
                        "store",
                        "sku",
                        "product_id",
                        "title",
                        "price",
                        "base_qty",
                        "base_unit",
                        "pack_count",
                        "in_stock",
                        "source_updated_at",
                        "valid_from",
                        "valid_to",
                        "is_current",
                    ),
                    row,
                    strict=True,
                )
            )
        )
        for row in rows
    )


def get_schema_gaps(
    connection: Connection[tuple[Any, ...]],
    *,
    store: str | None = None,
    limit: int = 100,
    offset: int = 0,
) -> SchemaGapPage:
    """Return a bounded, deterministically ordered page of observed unmapped fields."""
    _require_idle(connection)
    _validate_page(limit, offset)
    if store is not None and (not isinstance(store, str) or not store.strip()):
        raise ValueError("store must be a non-empty string when provided")
    normalized_store = store.strip() if store is not None else None
    total_row = connection.execute(
        """
        SELECT count(*) FROM schema_gaps
        WHERE (%s::text IS NULL OR store = %s)
        """,
        (normalized_store, normalized_store),
    ).fetchone()
    if total_row is None:
        raise RuntimeError("schema-gap count query returned no row")
    total = total_row[0]
    rows = connection.execute(
        """
        SELECT store, field_path, inferred_type, sample_value, seen_count,
               first_seen_at, last_seen_at
        FROM schema_gaps
        WHERE (%s::text IS NULL OR store = %s)
        ORDER BY store, field_path, inferred_type
        LIMIT %s OFFSET %s
        """,
        (normalized_store, normalized_store, limit, offset),
    ).fetchall()
    return SchemaGapPage(
        items=tuple(
            SchemaGapItem(
                store=row[0],
                field_path=row[1],
                inferred_type=row[2],
                sample_value=row[3],
                seen_count=row[4],
                first_seen_at=row[5],
                last_seen_at=row[6],
            )
            for row in rows
        ),
        total=total,
        limit=limit,
        offset=offset,
    )


def get_freshness_report(
    connection: Connection[tuple[Any, ...]],
    *,
    sla_seconds: int = DEFAULT_FRESHNESS_SLA_SECONDS,
    checked_at: datetime | None = None,
) -> FreshnessReport:
    """Flag stores with no recent clean completed snapshot."""
    _require_idle(connection)
    if isinstance(sla_seconds, bool) or not isinstance(sla_seconds, int) or sla_seconds < 1:
        raise ValueError("sla_seconds must be a positive integer")
    as_of = checked_at or datetime.now(UTC)
    if as_of.tzinfo is None or as_of.utcoffset() is None:
        raise ValueError("checked_at must be timezone-aware")
    as_of = as_of.astimezone(UTC)
    rows = connection.execute(
        """
        WITH stores AS (
            SELECT DISTINCT store FROM sync_runs
        ), clean_syncs AS (
            SELECT store, max(completed_at) AS last_clean_sync
            FROM sync_runs
            WHERE status = 'COMPLETED'
              AND run_type = 'SNAPSHOT'
              AND cardinality(quarantine_reasons) = 0
            GROUP BY store
        )
        SELECT stores.store, clean_syncs.last_clean_sync
        FROM stores
        LEFT JOIN clean_syncs USING (store)
        ORDER BY stores.store
        """
    ).fetchall()
    statuses: list[StoreFreshness] = []
    for store, last_clean_sync in rows:
        if last_clean_sync is None:
            age_seconds = None
            stale = True
        else:
            age = max(0.0, (as_of - last_clean_sync).total_seconds())
            age_seconds = int(age)
            stale = age > sla_seconds
        statuses.append(
            StoreFreshness(
                store=store,
                last_clean_sync=last_clean_sync,
                age_seconds=age_seconds,
                stale=stale,
            )
        )
    store_statuses = tuple(statuses)
    return FreshnessReport(
        checked_at=as_of,
        sla_seconds=sla_seconds,
        healthy=all(not store.stale for store in store_statuses),
        stores=store_statuses,
    )


def _validate_page(limit: int, offset: int) -> None:
    if isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= 500:
        raise ValueError("limit must be between 1 and 500")
    if isinstance(offset, bool) or not isinstance(offset, int) or offset < 0:
        raise ValueError("offset must be a non-negative integer")


def _require_idle(connection: Connection[tuple[Any, ...]]) -> None:
    if connection.info.transaction_status is not TransactionStatus.IDLE:
        raise RuntimeError("read queries require an idle connection")
