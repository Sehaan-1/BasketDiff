"""Bounded read queries used by FastAPI and operator reports."""

import os
from datetime import UTC, datetime
from typing import Any

from psycopg import Connection
from psycopg.pq import TransactionStatus

from basketdiff.db.read_models import (
    FreshnessReport,
    OfferHistoryRecord,
    PartnerSchemaChangeReport,
    PartnerSchemaChanges,
    SchemaChangeField,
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


def get_schema_change_report(
    connection: Connection[tuple[Any, ...]],
    *,
    store: str | None = None,
    since: datetime | None = None,
    limit: int = 100,
    generated_at: datetime | None = None,
) -> PartnerSchemaChangeReport:
    """Return newly seen schema-gap fields grouped by partner/store.

    ``since`` filters on ``first_seen_at`` (fields first observed at or after
    that instant); a naive ``since`` is interpreted as UTC. Fields are
    newest-first within each partner, partners are ordered by store, and
    ``limit`` bounds the number of fields returned (``truncated`` reports
    whether the matching total exceeds it).
    """
    _require_idle(connection)
    if isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= 500:
        raise ValueError("limit must be between 1 and 500")
    if store is not None and (not isinstance(store, str) or not store.strip()):
        raise ValueError("store must be a non-empty string when provided")
    normalized_store = store.strip() if store is not None else None
    normalized_since = None
    if since is not None:
        if not isinstance(since, datetime):
            raise ValueError("since must be a datetime when provided")
        normalized_since = (
            since
            if since.tzinfo is not None and since.utcoffset() is not None
            else since.replace(tzinfo=UTC)
        )
        normalized_since = normalized_since.astimezone(UTC)
    as_of = generated_at or datetime.now(UTC)
    if as_of.tzinfo is None or as_of.utcoffset() is None:
        raise ValueError("generated_at must be timezone-aware")
    as_of = as_of.astimezone(UTC)

    totals = connection.execute(
        """
        SELECT count(*)::bigint, count(DISTINCT store)::bigint,
               COALESCE(sum(seen_count), 0)::bigint
        FROM schema_gaps
        WHERE (%s::text IS NULL OR store = %s)
          AND (%s::timestamptz IS NULL OR first_seen_at >= %s)
        """,
        (normalized_store, normalized_store, normalized_since, normalized_since),
    ).fetchone()
    if totals is None:
        raise RuntimeError("schema-change totals query returned no row")
    total_fields, total_stores, total_seen = (int(totals[0]), int(totals[1]), int(totals[2]))

    rows = connection.execute(
        """
        SELECT store, field_path, inferred_type, sample_value, seen_count,
               first_seen_at, last_seen_at
        FROM schema_gaps
        WHERE (%s::text IS NULL OR store = %s)
          AND (%s::timestamptz IS NULL OR first_seen_at >= %s)
        ORDER BY first_seen_at DESC, store, field_path, inferred_type
        LIMIT %s
        """,
        (normalized_store, normalized_store, normalized_since, normalized_since, limit),
    ).fetchall()

    fields_by_store: dict[str, list[SchemaChangeField]] = {}
    for row in rows:
        field = SchemaChangeField(
            store=row[0],
            field_path=row[1],
            inferred_type=row[2],
            sample_value=row[3],
            seen_count=int(row[4]),
            first_seen_at=row[5],
            last_seen_at=row[6],
        )
        fields_by_store.setdefault(field.store, []).append(field)

    partners = tuple(
        PartnerSchemaChanges(
            store=store_name,
            fields=tuple(fields),
            field_count=len(fields),
            total_seen_count=sum(field.seen_count for field in fields),
        )
        for store_name, fields in sorted(fields_by_store.items())
    )
    return PartnerSchemaChangeReport(
        generated_at=as_of,
        since=normalized_since,
        total_fields=total_fields,
        total_stores=total_stores,
        total_seen_count=total_seen,
        truncated=total_fields > len(rows),
        partners=partners,
    )


def get_freshness_report(
    connection: Connection[tuple[Any, ...]],
    *,
    sla_seconds: int = DEFAULT_FRESHNESS_SLA_SECONDS,
    checked_at: datetime | None = None,
) -> FreshnessReport:
    """Flag stores with no recent clean completed snapshot, with a per-store scorecard.

    Each store also reports its latest run (by ``run_seq``): status,
    accepted/rejected counts, the last quarantine reason(s), and the store's
    schema-gap count. ``accepted_count`` is the latest run's staged/validated
    offer count from ``quality_metrics.incoming_sku_count`` when present
    (so a quarantined run reports what it staged, not zero applied offers),
    falling back to new+changed+unchanged applied offers for runs recorded
    before quality metrics existed. ``rejected_count`` counts that run's DLQ
    rows. ``schema_gap_count`` counts distinct schema-gap observations for
    the store, matching the ``total`` of the schema-gaps endpoint.
    """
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
        ), latest_runs AS (
            SELECT DISTINCT ON (store)
                   store, id, status, started_at,
                   new_offer_count, changed_offer_count, unchanged_offer_count,
                   quality_metrics
            FROM sync_runs
            ORDER BY store, run_seq DESC NULLS LAST, started_at DESC, id DESC
        ), latest_dlq AS (
            SELECT sync_run_id, count(*)::bigint AS rejected_count
            FROM dlq_items
            WHERE sync_run_id IS NOT NULL
            GROUP BY sync_run_id
        ), last_quarantine AS (
            SELECT DISTINCT ON (store) store, quarantine_reasons
            FROM sync_runs
            WHERE cardinality(quarantine_reasons) > 0
            ORDER BY store, run_seq DESC NULLS LAST, started_at DESC, id DESC
        ), schema_gap_counts AS (
            SELECT store, count(*)::bigint AS schema_gap_count
            FROM schema_gaps
            GROUP BY store
        )
        SELECT stores.store,
               clean_syncs.last_clean_sync,
               latest_runs.id::text,
               latest_runs.status,
               latest_runs.started_at,
               COALESCE(
                   CASE WHEN latest_runs.quality_metrics->>'incoming_sku_count' ~ '^[0-9]+$'
                        THEN (latest_runs.quality_metrics->>'incoming_sku_count')::bigint
                   END,
                   (latest_runs.new_offer_count
                    + latest_runs.changed_offer_count
                    + latest_runs.unchanged_offer_count)::bigint,
                   0
               ) AS accepted_count,
               COALESCE(latest_dlq.rejected_count, 0) AS rejected_count,
               COALESCE(last_quarantine.quarantine_reasons, ARRAY[]::text[])
                   AS last_quarantine_reasons,
               COALESCE(schema_gap_counts.schema_gap_count, 0) AS schema_gap_count
        FROM stores
        LEFT JOIN clean_syncs USING (store)
        LEFT JOIN latest_runs USING (store)
        LEFT JOIN latest_dlq ON latest_dlq.sync_run_id = latest_runs.id
        LEFT JOIN last_quarantine USING (store)
        LEFT JOIN schema_gap_counts USING (store)
        ORDER BY stores.store
        """
    ).fetchall()
    statuses: list[StoreFreshness] = []
    for (
        store,
        last_clean_sync,
        latest_run_id,
        latest_run_status,
        latest_run_started_at,
        accepted_count,
        rejected_count,
        quarantine_reasons,
        schema_gap_count,
    ) in rows:
        if last_clean_sync is None:
            age_seconds = None
            stale = True
        else:
            age = max(0.0, (as_of - last_clean_sync).total_seconds())
            age_seconds = int(age)
            stale = age > sla_seconds
        reasons = tuple(str(reason) for reason in (quarantine_reasons or ()))
        statuses.append(
            StoreFreshness(
                store=store,
                last_clean_sync=last_clean_sync,
                age_seconds=age_seconds,
                stale=stale,
                latest_run_id=latest_run_id,
                latest_run_status=latest_run_status,
                latest_run_started_at=latest_run_started_at,
                accepted_count=int(accepted_count or 0),
                rejected_count=int(rejected_count or 0),
                last_quarantine_reason=reasons[0] if reasons else None,
                last_quarantine_reasons=reasons,
                schema_gap_count=int(schema_gap_count or 0),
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
