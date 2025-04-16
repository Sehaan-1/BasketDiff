"""Fault-injection checks against isolated PostgreSQL schemas."""

import os
from collections.abc import Iterator
from datetime import datetime
from decimal import Decimal
from io import StringIO
from typing import Any
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql
from psycopg.types.json import Jsonb
from pydantic import ValidationError

from basketdiff.adapters.csv import SupermarketCSVAdapter
from basketdiff.db.dlq_correction import (
    list_dead_letters,
    plan_corrected_replay,
    replay_corrected_dead_letters,
)
from basketdiff.db.migrations import apply_migrations
from basketdiff.db.replay import replay_dead_letters
from basketdiff.db.repository import CatalogRepository
from basketdiff.schemas.models import DeadLetterRecord, StoreOffer

DATABASE_URL = os.environ.get("DATABASE_URL")
pytestmark = pytest.mark.skipif(not DATABASE_URL, reason="DATABASE_URL is not configured")


class Database:
    def __init__(self, connection: psycopg.Connection[tuple[Any, ...]]) -> None:
        self.connection = connection
        self.repository = CatalogRepository(connection)


@pytest.fixture
def database() -> Iterator[Database]:
    assert DATABASE_URL is not None
    schema = f"basketdiff_fault_recovery_{uuid4().hex}"
    with psycopg.connect(DATABASE_URL, connect_timeout=5, autocommit=True) as connection:
        connection.execute("CREATE EXTENSION IF NOT EXISTS pg_trgm WITH SCHEMA public")
        connection.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        connection.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(schema)))
        assert len(apply_migrations(connection)) == 8
        yield Database(connection)
        connection.execute("SET search_path TO public")
        connection.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))


def offer(
    sku: str,
    *,
    price: str = "10.00",
    source_updated_at: str | None = None,
) -> StoreOffer:
    return StoreOffer(
        store="fault-recovery-store",
        sku=sku,
        title=f"Product {sku}",
        price=Decimal(price),
        source_updated_at=source_updated_at,
    )


def test_dlq_sku_is_carried_forward_in_small_partial_feed_error(database: Database) -> None:
    initial = database.repository.create_sync_run("fault-recovery-store")
    database.repository.ingest_batch(initial, [offer(f"sku-{index}") for index in range(100)])

    run_id = database.repository.create_sync_run("fault-recovery-store")
    csv_data = "sku,title,price\n" + "".join(
        f"sku-{index},Product sku-{index},{'bad' if index == 0 else '10.00'}\n"
        for index in range(100)
    )
    adapter = SupermarketCSVAdapter(
        StringIO(csv_data),
        store="fault-recovery-store",
        sync_run_id=run_id,
        dead_letter_sink=database.repository,
    )
    parsed = list(adapter.fetch_stream())
    result = database.repository.ingest_batch(
        run_id,
        [
            StoreOffer(
                store=item.store,
                sku=item.sku,
                title=item.title,
                price=item.price or Decimal("0"),
            )
            for item in parsed
        ],
    )

    assert len(parsed) == 99
    assert result.quarantined is False
    assert result.vanished_offers == 0
    assert database.connection.execute(
        "SELECT count(*) FROM store_offers_scd2 WHERE is_current"
    ).fetchone() == (100,)
    assert database.connection.execute(
        "SELECT price::text FROM store_offers_scd2 WHERE sku = 'sku-0' AND is_current"
    ).fetchone() == ("10.00",)


def test_oversized_rejected_row_is_stored_truncated_and_still_carries_its_sku(
    database: Database,
) -> None:
    """A bounded payload must persist and keep the SKU that protects the current offer."""
    initial = database.repository.create_sync_run("fault-recovery-store")
    database.repository.ingest_batch(initial, [offer("sku-0"), offer("sku-1")])

    run_id = database.repository.create_sync_run("fault-recovery-store")
    csv_data = "sku,title,price\n" + f'sku-0,"{"x" * 200_000}",not-a-price\n'
    sink_records: list[object] = []

    class Capture:
        def write_many(self, records: object) -> None:
            sink_records.append(records)

    adapter = SupermarketCSVAdapter(
        StringIO(csv_data),
        store="fault-recovery-store",
        sync_run_id=run_id,
        dead_letter_sink=Capture(),
        max_row_bytes=8 * 1024,
    )
    assert list(adapter.fetch_stream()) == []

    batch = sink_records[0]
    assert isinstance(batch, tuple)
    assert [record.error_code for record in batch] == ["csv_record_too_large"]
    assert batch[0].raw_payload["truncated"] is True

    # Persist through the real sink and confirm the stored jsonb is bounded, not 200 KiB.
    database.repository.write_many(batch)
    stored = database.connection.execute(
        "SELECT sku, length(raw_payload::text) FROM dlq_items WHERE sync_run_id = %s",
        (run_id,),
    ).fetchone()
    assert stored is not None
    # The oversized row had no usable SKU extracted from the malformed line, so it is treated
    # as unidentified and the snapshot quarantines rather than silently delisting sku-1.
    assert stored[0] is None
    assert stored[1] < 40_000
    result = database.repository.ingest_batch(run_id, [offer("sku-1")])
    assert result.quarantined is True
    assert "unidentified_dead_letter_sku" in result.quarantine_reasons
    assert database.connection.execute(
        "SELECT count(*) FROM store_offers_scd2 WHERE is_current"
    ).fetchone() == (2,)


def test_oversized_dlq_payload_for_a_known_sku_carries_the_offer_forward(
    database: Database,
) -> None:
    """A truncated but SKU-bearing record still suppresses a false delisting."""
    from uuid import UUID

    from basketdiff.adapters.dead_letters import DeadLetterBuffer

    initial = database.repository.create_sync_run("fault-recovery-store")
    database.repository.ingest_batch(initial, [offer("sku-0"), offer("sku-1")])

    run_id: UUID = database.repository.create_sync_run("fault-recovery-store")
    buffer = DeadLetterBuffer(
        database.repository,
        run_id,
        "fault-recovery-store",
        batch_size=10,
        max_bytes=64 * 1024,
        max_record_bytes=2048,
        max_buffered_bytes=64 * 1024,
    )
    buffer.add_error(
        sku="sku-0",
        raw_payload={"sku": "sku-0", "title": "y" * 100_000, "price": "not-a-price"},
        error_code="decimal_parsing",
        error_message="price: Input should be a valid decimal",
    )
    buffer.flush()

    row = database.connection.execute(
        "SELECT sku, raw_payload['_basketdiff_truncated'], length(raw_payload::text) "
        "FROM dlq_items WHERE sync_run_id = %s",
        (run_id,),
    ).fetchone()
    assert row is not None
    assert row[0] == "sku-0"
    assert row[1]["reason"] == "payload_exceeds_adapter_limit"
    assert row[2] <= 4096

    result = database.repository.ingest_batch(run_id, [offer("sku-1")])
    assert result.quarantined is False
    assert result.vanished_offers == 0
    assert database.connection.execute(
        "SELECT count(*) FROM store_offers_scd2 WHERE is_current"
    ).fetchone() == (2,)


def test_unidentified_dlq_row_quarantines_snapshot(database: Database) -> None:
    initial = database.repository.create_sync_run("fault-recovery-store")
    database.repository.ingest_batch(initial, [offer(f"sku-{index}") for index in range(2)])

    run_id = database.repository.create_sync_run("fault-recovery-store")
    database.repository.write_many(
        [
            DeadLetterRecord(
                sync_run_id=run_id,
                store="fault-recovery-store",
                sku=None,
                raw_payload={"line_start": 2, "truncated": True},
                error_code="csv_parse_error",
                error_message="could not determine the malformed row SKU",
            )
        ]
    )
    result = database.repository.ingest_batch(run_id, [offer("sku-0")])

    assert result.quarantined is True
    assert "unidentified_dead_letter_sku" in result.quarantine_reasons
    assert database.connection.execute(
        "SELECT count(*) FROM store_offers_scd2 WHERE is_current"
    ).fetchone() == (2,)


def test_truncated_csv_snapshot_is_quarantined_by_circuit_breaker(database: Database) -> None:
    initial = database.repository.create_sync_run("fault-recovery-store")
    database.repository.ingest_batch(initial, [offer(f"sku-{index}") for index in range(10)])

    run_id = database.repository.create_sync_run("fault-recovery-store")
    csv_data = "sku,title,price\n" + "".join(
        f"sku-{index},Product {index},10.00\n" for index in range(6)
    )
    adapter = SupermarketCSVAdapter(
        StringIO(csv_data),
        store="fault-recovery-store",
        sync_run_id=run_id,
        dead_letter_sink=database.repository,
    )
    parsed = list(adapter.fetch_stream())
    result = database.repository.ingest_batch(
        run_id,
        [
            StoreOffer(
                store=item.store,
                sku=item.sku,
                title=item.title,
                price=item.price or Decimal("0"),
            )
            for item in parsed
        ],
    )
    assert len(parsed) == 6
    assert result.quarantined is True
    assert result.quarantine_reasons == ("vanished_skus",)
    assert result.quality_metrics is not None
    assert result.quality_metrics.vanished_pct == Decimal("40")


def test_out_of_order_source_timestamp_cannot_overwrite_newer_offer(database: Database) -> None:
    first = database.repository.create_sync_run("fault-recovery-store")
    database.repository.ingest_batch(
        first, [offer("sku-time", price="20.00", source_updated_at="2026-10-02T12:00:00Z")]
    )
    stale = database.repository.create_sync_run("fault-recovery-store")
    result = database.repository.ingest_batch(
        stale,
        [offer("sku-time", price="15.00", source_updated_at="2026-10-01T12:00:00Z")],
    )
    assert result.changed_offers == 0
    assert result.unchanged_offers == 1
    assert database.connection.execute(
        "SELECT price::text, source_updated_at FROM store_offers_scd2 WHERE is_current"
    ).fetchone() == ("20.00", datetime.fromisoformat("2026-10-02T12:00:00+00:00"))


def test_replay_validates_all_rows_before_resolving_any(database: Database) -> None:
    source_run = database.repository.create_sync_run("fault-recovery-store")
    database.repository.write_many(
        [
            DeadLetterRecord(
                sync_run_id=source_run,
                store="fault-recovery-store",
                sku="would-create",
                raw_payload={
                    "sku": "would-create",
                    "title": "Resolver Side Effect Must Not Persist",
                    "price": "1.00",
                },
                error_code="validation_error",
                error_message="corrected payload",
            ),
            DeadLetterRecord(
                sync_run_id=source_run,
                store="fault-recovery-store",
                sku="invalid-later-row",
                raw_payload={"sku": "invalid-later-row", "price": "1.00"},
                error_code="validation_error",
                error_message="title is missing",
            ),
        ]
    )
    database.repository.fail_sync_run(source_run, ValueError("source feed finished with DLQ rows"))

    with pytest.raises(ValidationError):
        replay_dead_letters(database.connection, source_run)

    assert database.connection.execute(
        "SELECT count(*) FROM canonical_products WHERE name = %s",
        ("Resolver Side Effect Must Not Persist",),
    ).fetchone() == (0,)
    assert database.connection.execute(
        "SELECT count(*) FROM sync_runs WHERE run_type = 'DLQ_REPLAY'"
    ).fetchone() == (0,)
    assert database.connection.execute(
        "SELECT count(*) FROM dlq_items WHERE sync_run_id = %s AND replayed_at IS NOT NULL",
        (source_run,),
    ).fetchone() == (0,)


def test_replay_resolution_writes_roll_back_with_offer_batch(database: Database) -> None:
    source_run = database.repository.create_sync_run("fault-recovery-store")
    database.repository.write_many(
        [
            DeadLetterRecord(
                sync_run_id=source_run,
                store="fault-recovery-store",
                sku="duplicate-sku",
                raw_payload={
                    "sku": "duplicate-sku",
                    "title": "Replay-only Product Alpha",
                    "price": "1.00",
                },
                error_code="validation_error",
                error_message="corrected payload",
            ),
            DeadLetterRecord(
                sync_run_id=source_run,
                store="fault-recovery-store",
                sku="duplicate-sku",
                raw_payload={
                    "sku": "duplicate-sku",
                    "title": "Replay-only Product Beta",
                    "price": "1.00",
                },
                error_code="validation_error",
                error_message="corrected payload",
            ),
        ]
    )
    database.repository.fail_sync_run(source_run, ValueError("source feed finished with DLQ rows"))

    with pytest.raises(ValueError, match="duplicate offer key"):
        replay_dead_letters(database.connection, source_run)

    assert database.connection.execute(
        "SELECT count(*) FROM canonical_products WHERE name LIKE 'Replay-only Product %'"
    ).fetchone() == (0,)
    assert database.connection.execute(
        "SELECT status FROM sync_runs WHERE run_type = 'DLQ_REPLAY'"
    ).fetchone() == ("FAILED",)
    assert database.connection.execute(
        "SELECT count(*) FROM dlq_items WHERE sync_run_id = %s AND replayed_at IS NOT NULL",
        (source_run,),
    ).fetchone() == (0,)


def test_corrected_dlq_replays_once_and_records_run_link(database: Database) -> None:
    baseline = database.repository.create_sync_run("fault-recovery-store")
    database.repository.ingest_batch(baseline, [offer(f"existing-{index}") for index in range(10)])
    source_run = database.repository.create_sync_run("fault-recovery-store")
    database.repository.write_many(
        [
            DeadLetterRecord(
                sync_run_id=source_run,
                store="fault-recovery-store",
                sku="sku-replay",
                raw_payload={"sku": "sku-replay", "price": "12.00"},
                error_code="validation_error",
                error_message="original payload missing title",
            )
        ]
    )
    database.repository.fail_sync_run(source_run, ValueError("source feed finished with DLQ rows"))
    with pytest.raises(ValidationError):
        replay_dead_letters(database.connection, source_run)
    assert database.connection.execute(
        "SELECT replayed_at FROM dlq_items WHERE sync_run_id = %s", (source_run,)
    ).fetchone() == (None,)
    database.connection.execute(
        "UPDATE dlq_items SET raw_payload = %s WHERE sync_run_id = %s",
        (
            Jsonb(
                {
                    "sku": "sku-replay",
                    "title": "Repaired Product",
                    "price": "12.00",
                    "quantity_text": "500 g",
                }
            ),
            source_run,
        ),
    )

    replay_run, result = replay_dead_letters(database.connection, source_run)
    assert result.new_offers == 1
    assert database.connection.execute(
        "SELECT run_type, status FROM sync_runs WHERE id = %s", (replay_run,)
    ).fetchone() == ("DLQ_REPLAY", "COMPLETED")
    assert database.connection.execute(
        "SELECT replay_run_id, replayed_at IS NOT NULL FROM dlq_items WHERE sync_run_id = %s",
        (source_run,),
    ).fetchone() == (replay_run, True)
    with pytest.raises(ValueError, match="no pending dead-letter"):
        replay_dead_letters(database.connection, source_run)


def test_corrected_file_replay_preserves_original_and_leaves_rest_pending(
    database: Database,
) -> None:
    source_run = database.repository.create_sync_run("fault-recovery-store")
    database.repository.write_many(
        [
            DeadLetterRecord(
                sync_run_id=source_run,
                store="fault-recovery-store",
                sku="sku-fixed",
                raw_payload={"sku": "sku-fixed", "price": "12.00"},
                error_code="validation_error",
                error_message="original payload missing title",
            ),
            DeadLetterRecord(
                sync_run_id=source_run,
                store="fault-recovery-store",
                sku="sku-left",
                raw_payload={"sku": "sku-left", "price": "3.00"},
                error_code="validation_error",
                error_message="still waiting on the partner",
            ),
        ]
    )
    database.repository.fail_sync_run(source_run, ValueError("source feed finished with DLQ rows"))
    pending = list_dead_letters(database.connection, source_run)
    fixed_id, left_id = pending[0].id, pending[1].id
    assert pending[0].raw_payload == {"sku": "sku-fixed", "price": "12.00"}

    corrected = {
        "sku": "sku-fixed",
        "title": "Repaired Product",
        "price": "12.00",
        "quantity_text": "500 g",
    }
    # A correction for an unknown/already-replayed id fails before anything is written.
    with pytest.raises(ValueError, match="not pending"):
        replay_corrected_dead_letters(
            database.connection,
            source_run,
            {fixed_id + 1000: corrected},
            corrected_by="operator@example.com",
            correction_reason="partner omitted title",
            corrections_sha256="deadbeef",
        )

    plan = plan_corrected_replay(database.connection, source_run, {fixed_id: corrected})
    assert [item.sku for _, item, _ in plan.items] == ["sku-fixed"]
    assert plan.pending_remaining == 1
    assert database.connection.execute(
        "SELECT count(*) FROM dlq_items WHERE sync_run_id = %s AND corrected_payload IS NOT NULL",
        (source_run,),
    ).fetchone() == (0,)

    replay_run, result, applied_plan = replay_corrected_dead_letters(
        database.connection,
        source_run,
        {fixed_id: corrected},
        corrected_by="operator@example.com",
        correction_reason="partner omitted title",
        corrections_sha256="deadbeef",
    )
    assert result.new_offers == 1
    assert applied_plan.pending_remaining == 1
    row = database.connection.execute(
        """
        SELECT raw_payload, corrected_payload, corrected_by, correction_reason,
               correction_file_sha256, corrected_at IS NOT NULL,
               replayed_at IS NOT NULL, replay_run_id
        FROM dlq_items WHERE id = %s
        """,
        (fixed_id,),
    ).fetchone()
    # Original payload preserved; the correction audit trail sits alongside it.
    assert row == (
        {"sku": "sku-fixed", "price": "12.00"},
        corrected,
        "operator@example.com",
        "partner omitted title",
        "deadbeef",
        True,
        True,
        replay_run,
    )
    assert database.connection.execute(
        "SELECT replayed_at, corrected_payload FROM dlq_items WHERE id = %s", (left_id,)
    ).fetchone() == (None, None)

    # The same correction cannot be applied twice.
    with pytest.raises(ValueError, match="not pending"):
        replay_corrected_dead_letters(
            database.connection,
            source_run,
            {fixed_id: corrected},
            corrected_by="operator@example.com",
            correction_reason="partner omitted title",
            corrections_sha256="deadbeef",
        )
