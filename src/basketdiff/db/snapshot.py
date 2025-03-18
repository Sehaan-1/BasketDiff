"""Relational staging and pre-commit comparison for complete store snapshots."""

import uuid
from collections.abc import Callable, Iterable
from decimal import Decimal
from typing import Any, cast

from psycopg import Connection

from basketdiff.db.circuit_breaker import FeedQualityMetrics
from basketdiff.db.fingerprints import content_hash
from basketdiff.schemas.models import NormalizedQuantity, StoreOffer, Unit

OfferUpserter = Callable[[uuid.UUID, StoreOffer], str]
OfferLocker = Callable[[tuple[StoreOffer, ...]], None]


class SnapshotStager:
    """Stage one run, calculate its quality report, and apply/expire SCD2 offers."""

    def __init__(
        self,
        connection: Connection[tuple[Any, ...]],
        upsert_offer: OfferUpserter,
        acquire_offer_locks: OfferLocker,
    ) -> None:
        self._connection = connection
        self._upsert_offer = upsert_offer
        self._acquire_offer_locks = acquire_offer_locks

    def acquire_store_lock(self, store: str) -> None:
        lock_key = f"snapshot:{len(store)}:{store}"
        self._connection.execute(
            "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
            (lock_key,),
        )

    def reject_other_quarantine(self, run_id: uuid.UUID, store: str) -> None:
        pending = self._connection.execute(
            """
            SELECT id FROM sync_runs
            WHERE store = %s AND status = 'QUARANTINED' AND id <> %s
            ORDER BY started_at
            LIMIT 1
            """,
            (store, run_id),
        ).fetchone()
        if pending is not None:
            raise ValueError(
                f"store {store!r} has a quarantined sync run awaiting approval: {pending[0]}"
            )

    def stage(self, run_id: uuid.UUID, offers: tuple[StoreOffer, ...]) -> None:
        with self._connection.cursor() as cursor:
            cursor.executemany(
                """
                INSERT INTO sync_run_offer_staging (
                    sync_run_id, store, sku, product_id, title, price,
                    base_qty, base_unit, pack_count, in_stock, source_updated_at, content_hash
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                [
                    (
                        run_id,
                        offer.store,
                        offer.sku,
                        offer.product_id,
                        offer.title,
                        offer.price,
                        offer.quantity.amount if offer.quantity is not None else None,
                        offer.quantity.unit if offer.quantity is not None else None,
                        offer.quantity.pack_count if offer.quantity is not None else None,
                        offer.in_stock,
                        offer.source_updated_at,
                        content_hash(offer),
                    )
                    for offer in offers
                ],
            )

    def preserve_dlq_current_offers(self, run_id: uuid.UUID, store: str) -> int:
        """Carry forward existing offers whose malformed source rows were DLQ'd.

        Existing staged data wins when the same SKU also had a valid row. The carried row is
        staged as unchanged input so a partial row-level failure cannot expire good live data.
        """
        cursor = self._connection.execute(
            """
            INSERT INTO sync_run_offer_staging (
                sync_run_id, store, sku, product_id, title, price,
                base_qty, base_unit, pack_count, in_stock, source_updated_at, content_hash
            )
            SELECT %s, active.store, active.sku, active.product_id, active.title,
                   active.price, active.base_qty, active.base_unit, active.pack_count,
                   active.in_stock, active.source_updated_at, active.content_hash
            FROM store_offers_scd2 AS active
            JOIN (
                SELECT DISTINCT store, sku
                FROM dlq_items
                WHERE sync_run_id = %s AND store = %s AND sku IS NOT NULL
            ) AS rejected USING (store, sku)
            WHERE active.store = %s AND active.is_current
            ON CONFLICT (sync_run_id, sku) DO NOTHING
            """,
            (run_id, run_id, store, store),
        )
        return cursor.rowcount

    def measure_quality(self, run_id: uuid.UUID, store: str) -> FeedQualityMetrics:
        counts = self._connection.execute(
            """
            WITH current_snapshot AS (
                SELECT sku, price FROM store_offers_scd2
                WHERE store = %s AND is_current
            ), incoming_snapshot AS (
                SELECT sku, price FROM sync_run_offer_staging WHERE sync_run_id = %s
            )
            SELECT
                (SELECT count(*) FROM current_snapshot),
                (SELECT count(*) FROM incoming_snapshot),
                (SELECT count(*) FROM current_snapshot old
                 WHERE NOT EXISTS (SELECT 1 FROM incoming_snapshot new WHERE new.sku = old.sku)),
                (SELECT count(*) FROM incoming_snapshot WHERE price = 0),
                (SELECT count(*) FROM current_snapshot old
                 JOIN incoming_snapshot new USING (sku) WHERE old.price > 0),
                (SELECT count(*) FROM current_snapshot old
                 JOIN incoming_snapshot new USING (sku)
                 WHERE old.price > 0 AND new.price > old.price * 3)
            """,
            (store, run_id),
        ).fetchone()
        if counts is None:
            raise RuntimeError("feed quality query returned no aggregate row")
        return FeedQualityMetrics.from_counts(
            prior_sku_count=counts[0],
            incoming_sku_count=counts[1],
            vanished_sku_count=counts[2],
            zero_price_count=counts[3],
            comparable_price_count=counts[4],
            price_spike_count=counts[5],
        )

    def apply(self, run_id: uuid.UUID, offers: Iterable[StoreOffer]) -> tuple[int, int, int]:
        new_offers = 0
        changed_offers = 0
        unchanged_offers = 0
        for offer in offers:
            outcome = self._upsert_offer(run_id, offer)
            if outcome == "new":
                new_offers += 1
            elif outcome == "changed":
                changed_offers += 1
            else:
                unchanged_offers += 1
        return new_offers, changed_offers, unchanged_offers

    def apply_staged(self, run_id: uuid.UUID) -> tuple[int, int, int]:
        rows = self._connection.execute(
            """
            SELECT store, sku, product_id, title, price, base_qty, base_unit,
                   pack_count, in_stock, source_updated_at
            FROM sync_run_offer_staging
            WHERE sync_run_id = %s ORDER BY sku
            """,
            (run_id,),
        ).fetchall()
        offers = tuple(self._staged_offer(row) for row in rows)
        self._acquire_offer_locks(offers)
        return self.apply(run_id, offers)

    def expire_missing(self, run_id: uuid.UUID, store: str) -> int:
        closed = self._connection.execute(
            """
            UPDATE store_offers_scd2 AS active
            SET is_current = false,
                valid_to = GREATEST(clock_timestamp(), active.valid_from + interval '1 microsecond')
            WHERE active.store = %s AND active.is_current
              AND NOT EXISTS (
                  SELECT 1 FROM sync_run_offer_staging AS incoming
                  WHERE incoming.sync_run_id = %s AND incoming.sku = active.sku
              )
            RETURNING active.sku
            """,
            (store, run_id),
        ).fetchall()
        return len(closed)

    @staticmethod
    def _staged_offer(row: tuple[Any, ...]) -> StoreOffer:
        quantity = None
        if row[5] is not None:
            quantity = NormalizedQuantity(
                amount=cast(Decimal, row[5]),
                unit=cast(Unit, row[6]),
                pack_count=cast(int, row[7]),
            )
        return StoreOffer(
            store=cast(str, row[0]),
            sku=cast(str, row[1]),
            product_id=cast(str | None, row[2]),
            title=cast(str, row[3]),
            price=cast(Decimal, row[4]),
            quantity=quantity,
            in_stock=cast(bool, row[8]),
            source_updated_at=cast(Any, row[9]),
        )
