"""Atomic SCD2 offer ingestion and schema-gap persistence."""

import json
import logging
import uuid
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from typing import Any

from psycopg import Connection
from psycopg.pq import TransactionStatus
from psycopg.types.json import Jsonb

from basketdiff.db.circuit_breaker import CircuitBreakerPolicy, FeedQualityMetrics
from basketdiff.db.fingerprints import content_hash
from basketdiff.db.snapshot import SnapshotStager
from basketdiff.schemas.models import DeadLetterRecord, SchemaGapObservation, StoreOffer

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class IngestionResult:
    """Per-batch counts returned only after the database transaction commits."""

    new_offers: int
    changed_offers: int
    unchanged_offers: int
    schema_gaps_recorded: int
    quarantined: bool = False
    quarantine_reasons: tuple[str, ...] = ()
    quality_metrics: FeedQualityMetrics | None = None
    vanished_offers: int = 0

    @property
    def new_history_versions(self) -> int:
        return self.new_offers + self.changed_offers


class CatalogRepository:
    """Persist runs, current offers, offer history, and schema-gap observations."""

    def __init__(
        self,
        connection: Connection[tuple[Any, ...]],
        circuit_breaker_policy: CircuitBreakerPolicy | None = None,
    ) -> None:
        self._connection = connection
        self._circuit_breaker_policy = circuit_breaker_policy or CircuitBreakerPolicy()
        self._snapshot = SnapshotStager(
            connection,
            self._upsert_offer,
            self._acquire_offer_locks,
        )

    def create_sync_run(self, store: str, *, run_type: str = "SNAPSHOT") -> uuid.UUID:
        """Create a committed run record before attempting its data transaction."""
        self._require_idle_connection()
        if not isinstance(store, str) or not store.strip():
            raise ValueError("store must be a non-empty string")
        if run_type not in {"SNAPSHOT", "DLQ_REPLAY"}:
            raise ValueError("run_type must be SNAPSHOT or DLQ_REPLAY")
        store = store.strip()
        run_id = uuid.uuid4()
        with self._connection.transaction():
            self._snapshot.acquire_store_lock(store)
            pending = self._connection.execute(
                """
                SELECT id FROM sync_runs
                WHERE store = %s AND status = 'QUARANTINED'
                ORDER BY started_at
                LIMIT 1
                """,
                (store,),
            ).fetchone()
            if pending is not None:
                raise ValueError(
                    f"store {store!r} has a quarantined sync run awaiting approval: {pending[0]}"
                )
            self._connection.execute(
                "INSERT INTO sync_runs (id, store, run_type) VALUES (%s, %s, %s)",
                (run_id, store, run_type),
            )
        logger.info("Started catalog sync", extra={"sync_run_id": str(run_id), "store": store})
        return run_id

    def fail_sync_run(self, run_id: uuid.UUID, error: Exception) -> None:
        """Mark a still-running sync failed after an adapter or CLI-level abort."""
        self._require_idle_connection()
        self._mark_run_failed(run_id, error)

    def write_many(self, records: Sequence[DeadLetterRecord]) -> None:
        """Durably write one bounded dead-letter batch for a still-running sync."""
        if not records:
            return
        self._require_idle_connection()
        run_id = records[0].sync_run_id
        store = records[0].store
        if any(record.sync_run_id != run_id or record.store != store for record in records):
            raise ValueError("a dead-letter batch must have one sync run and store")

        with self._connection.transaction():
            run = self._connection.execute(
                "SELECT store, status FROM sync_runs WHERE id = %s FOR SHARE",
                (run_id,),
            ).fetchone()
            if run is None or run[0] != store or run[1] != "RUNNING":
                raise ValueError("dead-letter records require a matching RUNNING sync run")
            with self._connection.cursor() as cursor:
                cursor.executemany(
                    """
                    INSERT INTO dlq_items (
                        sync_run_id, store, sku, raw_payload, error_code, error_message
                    ) VALUES (%s, %s, %s, %s, %s, %s)
                    """,
                    [
                        (
                            record.sync_run_id,
                            record.store,
                            record.sku,
                            Jsonb(
                                record.raw_payload,
                                dumps=lambda value: json.dumps(
                                    value,
                                    ensure_ascii=False,
                                    allow_nan=False,
                                    separators=(",", ":"),
                                ),
                            ),
                            record.error_code,
                            record.error_message,
                        )
                        for record in records
                    ],
                )
        logger.info(
            "Stored dead-letter batch",
            extra={"sync_run_id": str(run_id), "store": store, "record_count": len(records)},
        )

    def ingest_batch(
        self,
        run_id: uuid.UUID,
        offers: Iterable[StoreOffer],
        schema_gaps: Iterable[SchemaGapObservation] = (),
        *,
        replay_dlq_item_ids: Sequence[int] = (),
        _allow_ambient_transaction: bool = False,
    ) -> IngestionResult:
        """Evaluate and apply one complete snapshot, quarantining suspicious feeds."""
        if _allow_ambient_transaction:
            if self._connection.info.transaction_status is TransactionStatus.IDLE:
                raise RuntimeError("ambient transaction must already be active")
        else:
            self._require_idle_connection()
        if any(
            isinstance(item_id, bool) or not isinstance(item_id, int) or item_id < 1
            for item_id in replay_dlq_item_ids
        ) or len(set(replay_dlq_item_ids)) != len(replay_dlq_item_ids):
            raise ValueError("replay DLQ item IDs must be unique positive integers")
        try:
            offer_batch = tuple(offers)
            gap_batch = tuple(schema_gaps)
            with self._connection.transaction():
                run = self._connection.execute(
                    "SELECT store, status, run_type FROM sync_runs WHERE id = %s FOR UPDATE",
                    (run_id,),
                ).fetchone()
                if run is None:
                    raise ValueError(f"sync run does not exist: {run_id}")
                run_store, run_status, run_type = run
                if replay_dlq_item_ids and run_type != "DLQ_REPLAY":
                    raise ValueError("DLQ replay items require a DLQ_REPLAY run")
                if run_status != "RUNNING":
                    raise ValueError(f"sync run is not RUNNING: {run_id}")
                self._validate_batch(run_store, offer_batch, gap_batch)
                self._snapshot.acquire_store_lock(run_store)
                self._snapshot.reject_other_quarantine(run_id, run_store)
                self._acquire_offer_locks(offer_batch)
                self._snapshot.stage(run_id, offer_batch)
                unidentified_dlq = False
                if run_type == "SNAPSHOT":
                    self._snapshot.preserve_dlq_current_offers(run_id, run_store)
                    unidentified_row = self._connection.execute(
                        """
                        SELECT EXISTS (
                            SELECT 1 FROM dlq_items
                            WHERE sync_run_id = %s AND store = %s AND sku IS NULL
                        )
                        """,
                        (run_id, run_store),
                    ).fetchone()
                    unidentified_dlq = unidentified_row is not None and unidentified_row[0]
                metrics = self._snapshot.measure_quality(run_id, run_store)
                if run_type == "SNAPSHOT":
                    reason_codes = list(self._circuit_breaker_policy.quarantine_reasons(metrics))
                    if unidentified_dlq:
                        reason_codes.append("unidentified_dead_letter_sku")
                    reasons = tuple(reason_codes)
                else:
                    reasons = ()

                for gap in gap_batch:
                    self._upsert_schema_gap(gap)

                if reasons:
                    self._connection.execute(
                        """
                        UPDATE sync_runs
                        SET status = 'QUARANTINED',
                            quarantined_at = clock_timestamp(),
                            quality_metrics = %s,
                            quarantine_reasons = %s
                        WHERE id = %s AND status = 'RUNNING'
                        """,
                        (Jsonb(metrics.to_report()), list(reasons), run_id),
                    )
                    result = IngestionResult(
                        new_offers=0,
                        changed_offers=0,
                        unchanged_offers=0,
                        schema_gaps_recorded=len(gap_batch),
                        quarantined=True,
                        quarantine_reasons=reasons,
                        quality_metrics=metrics,
                    )
                else:
                    new_offers, changed_offers, unchanged_offers = self._snapshot.apply(
                        run_id, offer_batch
                    )
                    vanished_offers = (
                        self._snapshot.expire_missing(run_id, run_store)
                        if run_type == "SNAPSHOT"
                        else 0
                    )
                    self._connection.execute(
                        "DELETE FROM sync_run_offer_staging WHERE sync_run_id = %s",
                        (run_id,),
                    )
                    self._connection.execute(
                        """
                        UPDATE sync_runs
                        SET status = 'COMPLETED',
                            completed_at = clock_timestamp(),
                            new_offer_count = %s,
                            changed_offer_count = %s,
                            unchanged_offer_count = %s,
                            vanished_offer_count = %s,
                            quality_metrics = %s,
                            quarantine_reasons = '{}'::text[]
                        WHERE id = %s AND status = 'RUNNING'
                        """,
                        (
                            new_offers,
                            changed_offers,
                            unchanged_offers,
                            vanished_offers,
                            Jsonb(metrics.to_report()),
                            run_id,
                        ),
                    )
                    result = IngestionResult(
                        new_offers=new_offers,
                        changed_offers=changed_offers,
                        unchanged_offers=unchanged_offers,
                        schema_gaps_recorded=len(gap_batch),
                        vanished_offers=vanished_offers,
                    )
                if replay_dlq_item_ids and not result.quarantined:
                    updated = self._connection.execute(
                        """
                        UPDATE dlq_items
                        SET replayed_at = clock_timestamp(), replay_run_id = %s
                        WHERE id = ANY(%s) AND replayed_at IS NULL
                        """,
                        (run_id, list(replay_dlq_item_ids)),
                    )
                    if updated.rowcount != len(replay_dlq_item_ids):
                        raise ValueError("one or more DLQ items were already replayed")
        except Exception as error:
            if not _allow_ambient_transaction:
                try:
                    self._mark_run_failed(run_id, error)
                except Exception:
                    logger.exception(
                        "Could not mark failed catalog sync",
                        extra={"sync_run_id": str(run_id)},
                    )
            logger.exception(
                "Catalog sync snapshot rolled back",
                extra={"sync_run_id": str(run_id)},
            )
            raise

        if result.quarantined:
            logger.warning(
                "Quarantined catalog sync snapshot",
                extra={
                    "sync_run_id": str(run_id),
                    "store": run_store,
                    "quarantine_reasons": result.quarantine_reasons,
                    "quality_metrics": result.quality_metrics.to_report()
                    if result.quality_metrics is not None
                    else {},
                },
            )
        else:
            logger.info(
                "Completed catalog sync",
                extra={
                    "sync_run_id": str(run_id),
                    "new_offers": result.new_offers,
                    "changed_offers": result.changed_offers,
                    "unchanged_offers": result.unchanged_offers,
                    "vanished_offers": result.vanished_offers,
                    "schema_gaps_recorded": result.schema_gaps_recorded,
                },
            )
        return result

    def approve_quarantined_run(self, run_id: uuid.UUID) -> IngestionResult:
        """Explicitly apply a retained snapshot; repeated approval is a no-op."""
        self._require_idle_connection()
        with self._connection.transaction():
            run = self._connection.execute(
                """
                SELECT store, status, approved_at, new_offer_count, changed_offer_count,
                       unchanged_offer_count, vanished_offer_count, quality_metrics,
                       quarantine_reasons
                FROM sync_runs WHERE id = %s FOR UPDATE
                """,
                (run_id,),
            ).fetchone()
            if run is None:
                raise ValueError(f"sync run does not exist: {run_id}")
            (
                store,
                status,
                approved_at,
                new_count,
                changed_count,
                unchanged_count,
                vanished_count,
                quality_report,
                stored_reasons,
            ) = run
            if status == "COMPLETED" and approved_at is not None:
                return IngestionResult(
                    new_count,
                    changed_count,
                    unchanged_count,
                    0,
                    quarantine_reasons=tuple(stored_reasons),
                    quality_metrics=FeedQualityMetrics.from_report(quality_report),
                    vanished_offers=vanished_count,
                )
            if status != "QUARANTINED":
                raise ValueError(f"sync run is not awaiting approval: {run_id}")

            self._snapshot.acquire_store_lock(store)
            new_count, changed_count, unchanged_count = self._snapshot.apply_staged(run_id)
            vanished_count = self._snapshot.expire_missing(run_id, store)
            self._connection.execute(
                """
                UPDATE sync_runs
                SET status = 'COMPLETED',
                    completed_at = clock_timestamp(),
                    approved_at = clock_timestamp(),
                    new_offer_count = %s,
                    changed_offer_count = %s,
                    unchanged_offer_count = %s,
                    vanished_offer_count = %s
                WHERE id = %s AND status = 'QUARANTINED'
                """,
                (new_count, changed_count, unchanged_count, vanished_count, run_id),
            )
            self._connection.execute(
                "DELETE FROM sync_run_offer_staging WHERE sync_run_id = %s",
                (run_id,),
            )
            result = IngestionResult(
                new_count,
                changed_count,
                unchanged_count,
                0,
                quarantine_reasons=tuple(stored_reasons),
                quality_metrics=FeedQualityMetrics.from_report(quality_report),
                vanished_offers=vanished_count,
            )
        logger.info(
            "Approved quarantined catalog sync",
            extra={"sync_run_id": str(run_id), "store": store},
        )
        return result

    def _require_idle_connection(self) -> None:
        if self._connection.info.transaction_status is not TransactionStatus.IDLE:
            raise RuntimeError("repository operations require an idle connection")

    def _validate_batch(
        self,
        run_store: str,
        offers: tuple[StoreOffer, ...],
        schema_gaps: tuple[SchemaGapObservation, ...],
    ) -> None:
        seen_keys: set[tuple[str, str]] = set()
        for offer in offers:
            key = (offer.store, offer.sku)
            if offer.store != run_store:
                raise ValueError("all offers must belong to the sync run store")
            if key in seen_keys:
                raise ValueError(f"duplicate offer key in batch: {offer.store}/{offer.sku}")
            seen_keys.add(key)
        if any(gap.store != run_store for gap in schema_gaps):
            raise ValueError("all schema gaps must belong to the sync run store")

    def _acquire_offer_locks(self, offers: tuple[StoreOffer, ...]) -> None:
        keys = sorted({(offer.store, offer.sku) for offer in offers})
        for store, sku in keys:
            # Length-prefixing avoids ambiguous concatenations; hash collisions only over-lock.
            lock_key = f"{len(store)}:{store}{sku}"
            self._connection.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
                (lock_key,),
            )

    def _upsert_offer(self, run_id: uuid.UUID, offer: StoreOffer) -> str:
        digest = content_hash(offer)
        current = self._connection.execute(
            """
            SELECT offer_version_id, content_hash, source_updated_at
            FROM store_offers_scd2
            WHERE store = %s AND sku = %s AND is_current
            FOR UPDATE
            """,
            (offer.store, offer.sku),
        ).fetchone()
        if current is not None:
            current_updated_at = current[2]
            incoming_updated_at = offer.source_updated_at
            if (
                current_updated_at is not None
                and incoming_updated_at is not None
                and incoming_updated_at < current_updated_at
            ):
                return "unchanged"
            if current[1].strip() == digest:
                if incoming_updated_at is not None and (
                    current_updated_at is None or incoming_updated_at > current_updated_at
                ):
                    self._connection.execute(
                        """
                        UPDATE store_offers_scd2
                        SET source_updated_at = %s
                        WHERE offer_version_id = %s AND is_current
                        """,
                        (incoming_updated_at, current[0]),
                    )
                return "unchanged"

        valid_from: object | None = None
        outcome = "new"
        if current is not None:
            outcome = "changed"
            closed = self._connection.execute(
                """
                UPDATE store_offers_scd2
                SET is_current = false,
                    valid_to = GREATEST(clock_timestamp(), valid_from + interval '1 microsecond')
                WHERE offer_version_id = %s AND is_current
                RETURNING valid_to
                """,
                (current[0],),
            ).fetchone()
            if closed is None:
                raise RuntimeError("current offer version disappeared while locked")
            valid_from = closed[0]

        quantity = offer.quantity
        self._connection.execute(
            """
            INSERT INTO store_offers_scd2 (
                sync_run_id, store, sku, product_id, title, price,
                base_qty, base_unit, pack_count, in_stock, source_updated_at,
                content_hash, valid_from, valid_to, is_current
            ) VALUES (
                %s, %s, %s, %s, %s, %s,
                %s, %s, %s, %s, %s,
                %s, COALESCE(%s, clock_timestamp()), NULL, true
            )
            """,
            (
                run_id,
                offer.store,
                offer.sku,
                offer.product_id,
                offer.title,
                offer.price,
                quantity.amount if quantity is not None else None,
                quantity.unit if quantity is not None else None,
                quantity.pack_count if quantity is not None else None,
                offer.in_stock,
                offer.source_updated_at,
                digest,
                valid_from,
            ),
        )
        return outcome

    def _upsert_schema_gap(self, gap: SchemaGapObservation) -> None:
        sample_json = Jsonb(
            gap.sample_value,
            dumps=lambda value: json.dumps(
                value, ensure_ascii=False, allow_nan=False, separators=(",", ":")
            ),
        )
        self._connection.execute(
            """
            INSERT INTO schema_gaps (
                store, field_path, inferred_type, sample_value, seen_count
            ) VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (store, field_path, inferred_type) DO UPDATE
            SET sample_value = EXCLUDED.sample_value,
                seen_count = schema_gaps.seen_count + EXCLUDED.seen_count,
                last_seen_at = clock_timestamp()
            """,
            (
                gap.store,
                gap.field_path,
                gap.inferred_type,
                sample_json,
                gap.seen_count,
            ),
        )

    def _mark_run_failed(self, run_id: uuid.UUID, error: Exception) -> None:
        with self._connection.transaction():
            self._connection.execute(
                """
                UPDATE sync_runs
                SET status = 'FAILED', completed_at = clock_timestamp(), failure_reason = %s
                WHERE id = %s AND status = 'RUNNING'
                """,
                (type(error).__name__, run_id),
            )
