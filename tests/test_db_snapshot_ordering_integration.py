"""Two-connection checks that snapshot application is ordered by run start, not arrival.

A store's snapshots are only monotonic in *start* order: a run created later is assumed to
carry a feed at least as fresh as an earlier one. These tests start runs on separate
connections, complete them out of order, and assert that the slower, older run can never
rewrite an already-applied newer snapshot.
"""

import os
from collections.abc import Iterator
from decimal import Decimal
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg import sql

from basketdiff.db.migrations import apply_migrations
from basketdiff.db.repository import CatalogRepository, IngestionResult, StaleSyncRunError
from basketdiff.schemas.models import StoreOffer

DATABASE_URL = os.environ.get("DATABASE_URL")
pytestmark = pytest.mark.skipif(not DATABASE_URL, reason="DATABASE_URL is not configured")

STORE = "ordering-store"


class DatabaseFixture:
    def __init__(self, connection: psycopg.Connection[tuple[Any, ...]], schema: str) -> None:
        self.connection = connection
        self.schema = schema
        self.repository = CatalogRepository(connection)

    def open_connection(self) -> tuple[CatalogRepository, psycopg.Connection[tuple[Any, ...]]]:
        """Return an independent autocommit connection for a second simulated worker."""
        assert DATABASE_URL is not None
        connection = psycopg.connect(DATABASE_URL, connect_timeout=5, autocommit=True)
        connection.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(self.schema)))
        return CatalogRepository(connection), connection


@pytest.fixture
def database() -> Iterator[DatabaseFixture]:
    if not DATABASE_URL:
        pytest.skip("DATABASE_URL is not configured")
    schema = f"basketdiff_ordering_{uuid4().hex}"
    with psycopg.connect(DATABASE_URL, connect_timeout=5, autocommit=True) as connection:
        connection.execute("CREATE EXTENSION IF NOT EXISTS pg_trgm WITH SCHEMA public")
        connection.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        connection.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(schema)))
        assert apply_migrations(connection)[-2] == "0006_sync_run_ordering.sql"
        yield DatabaseFixture(connection, schema)
        connection.execute("SET search_path TO public")
        connection.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))


def offer(sku: str, *, price: str = "10.00") -> StoreOffer:
    return StoreOffer(store=STORE, sku=sku, title=f"Product {sku}", price=Decimal(price))


def snapshot(count: int = 10) -> list[StoreOffer]:
    return [offer(f"sku-{index}") for index in range(count)]


def current_offers(database: DatabaseFixture) -> dict[str, str]:
    rows = database.connection.execute(
        "SELECT sku, price::text FROM store_offers_scd2 WHERE is_current ORDER BY sku"
    ).fetchall()
    return dict(rows)


def run_state(database: DatabaseFixture, run_id: UUID) -> tuple[str, UUID | None]:
    row = database.connection.execute(
        "SELECT status, superseded_by FROM sync_runs WHERE id = %s", (run_id,)
    ).fetchone()
    assert row is not None
    return row[0], row[1]


def test_late_older_run_cannot_overwrite_newer_completed_snapshot(
    database: DatabaseFixture,
) -> None:
    """The slower, older feed finishes last and must not apply."""
    database.repository.ingest_batch(database.repository.create_sync_run(STORE), snapshot())

    older_repository, older_connection = database.open_connection()
    newer_repository, newer_connection = database.open_connection()
    try:
        # Both workers start a snapshot before either applies one; start order is older->newer.
        older_run = older_repository.create_sync_run(STORE)
        newer_run = newer_repository.create_sync_run(STORE)
        assert run_state(database, older_run) == ("RUNNING", None)
        assert run_state(database, newer_run) == ("RUNNING", None)

        # The newer feed applies first: it delists sku-9 and raises sku-0 to 20.00.
        newer_offers = [
            offer(f"sku-{index}", price="20.00" if index == 0 else "10.00") for index in range(9)
        ]
        newer_result = newer_repository.ingest_batch(newer_run, newer_offers)
        assert newer_result.quarantined is False
        assert newer_result.changed_offers == 1
        assert newer_result.vanished_offers == 1
        assert run_state(database, newer_run) == ("COMPLETED", None)
        # The older run is still RUNNING: a newer *completion* fences it, not a newer start.
        assert run_state(database, older_run) == ("RUNNING", None)

        # The older feed is a complete snapshot of the pre-change catalog. Applying it would
        # resurrect sku-9 and regress sku-0 back to 10.00.
        with pytest.raises(StaleSyncRunError) as refusal:
            older_repository.ingest_batch(older_run, snapshot())
    finally:
        older_connection.close()
        newer_connection.close()

    assert refusal.value.run_id == older_run
    assert refusal.value.superseded_by == newer_run
    assert isinstance(refusal.value, ValueError)

    # The stale run is retired, not failed, and leaves no staged snapshot behind.
    assert run_state(database, older_run) == ("SUPERSEDED", newer_run)
    assert database.connection.execute(
        "SELECT completed_at IS NOT NULL, failure_reason FROM sync_runs WHERE id = %s",
        (older_run,),
    ).fetchone() == (True, None)
    assert database.connection.execute(
        "SELECT count(*) FROM sync_run_offer_staging WHERE sync_run_id = %s", (older_run,)
    ).fetchone() == (0,)
    assert current_offers(database) == {
        **{f"sku-{index}": "10.00" for index in range(1, 9)},
        "sku-0": "20.00",
    }
    assert database.connection.execute(
        "SELECT count(*) FROM store_offers_scd2 scd "
        "JOIN sync_runs run ON run.id = scd.sync_run_id "
        "WHERE scd.is_current AND run.id = %s",
        (older_run,),
    ).fetchone() == (0,)


def test_newer_snapshot_applies_while_older_run_is_still_running(
    database: DatabaseFixture,
) -> None:
    """A newer feed must never be blocked just because a stale run is still in flight."""
    database.repository.ingest_batch(database.repository.create_sync_run(STORE), snapshot())

    older_repository, older_connection = database.open_connection()
    newer_repository, newer_connection = database.open_connection()
    try:
        older_run = older_repository.create_sync_run(STORE)
        newer_run = newer_repository.create_sync_run(STORE)
        result = newer_repository.ingest_batch(
            newer_run, [offer("sku-0", price="12.00")] + snapshot()[1:]
        )
    finally:
        older_connection.close()
        newer_connection.close()

    assert result.changed_offers == 1
    # Only one snapshot is ever active for the store, and it is the newer one.
    assert database.connection.execute(
        "SELECT id FROM sync_runs WHERE store = %s AND status IN ('RUNNING', 'QUARANTINED')",
        (STORE,),
    ).fetchall() == [(older_run,)]
    assert current_offers(database)["sku-0"] == "12.00"


def test_stale_run_created_before_quarantine_never_blocks_later_syncs_forever(
    database: DatabaseFixture,
) -> None:
    """A retired stale run is terminal, so the store keeps making progress."""
    database.repository.ingest_batch(database.repository.create_sync_run(STORE), snapshot())

    stale_repository, stale_connection = database.open_connection()
    try:
        stale_run = stale_repository.create_sync_run(STORE)
        newer_run = database.repository.create_sync_run(STORE)
        database.repository.ingest_batch(
            newer_run, [offer("sku-0", price="11.00")] + snapshot()[1:]
        )
        with pytest.raises(StaleSyncRunError):
            stale_repository.ingest_batch(stale_run, snapshot())

        # SUPERSEDED is terminal: it neither blocks new runs nor can be retried.
        follow_up = database.repository.create_sync_run(STORE)
        applied = database.repository.ingest_batch(
            follow_up, [offer("sku-0", price="13.00")] + snapshot()[1:]
        )
        assert applied.changed_offers == 1
        with pytest.raises(ValueError, match="not RUNNING"):
            stale_repository.ingest_batch(stale_run, snapshot())
    finally:
        stale_connection.close()

    assert current_offers(database)["sku-0"] == "13.00"
    assert run_state(database, stale_run) == ("SUPERSEDED", newer_run)


def test_approving_a_quarantine_older_than_an_applied_snapshot_is_refused(
    database: DatabaseFixture,
) -> None:
    """Approval honours start order even for a legacy/quarantined run row."""
    database.repository.ingest_batch(database.repository.create_sync_run(STORE), snapshot())
    quarantined_run = database.repository.create_sync_run(STORE)
    result = database.repository.ingest_batch(quarantined_run, snapshot(4))
    assert result.quarantined is True
    assert run_state(database, quarantined_run)[0] == "QUARANTINED"

    # Simulate a newer snapshot completing while this quarantine was pending (a state that
    # older deployments could produce). It is inserted directly so the test does not depend
    # on a path that current code already blocks.
    newer_run = uuid4()
    database.connection.execute(
        """
        INSERT INTO sync_runs (id, store, status, started_at, completed_at)
        VALUES (%s, %s, 'COMPLETED', clock_timestamp(), clock_timestamp())
        """,
        (newer_run, STORE),
    )

    with pytest.raises(StaleSyncRunError) as refusal:
        database.repository.approve_quarantined_run(quarantined_run)

    assert refusal.value.superseded_by == newer_run
    assert run_state(database, quarantined_run) == ("SUPERSEDED", newer_run)
    assert database.connection.execute(
        "SELECT count(*) FROM sync_run_offer_staging WHERE sync_run_id = %s",
        (quarantined_run,),
    ).fetchone() == (0,)
    assert len(current_offers(database)) == 10
    assert current_offers(database)["sku-0"] == "10.00"


def test_dlq_replay_before_a_newer_snapshot_still_applies_its_own_skus(
    database: DatabaseFixture,
) -> None:
    """Partial replay runs are not full snapshots, so start-order fencing leaves them alone."""
    database.repository.ingest_batch(database.repository.create_sync_run(STORE), snapshot())

    replay_run = database.repository.create_sync_run(STORE, run_type="DLQ_REPLAY")
    newer_run = database.repository.create_sync_run(STORE)
    database.repository.ingest_batch(newer_run, [offer("sku-0", price="14.00")] + snapshot()[1:])

    replayed = database.repository.ingest_batch(replay_run, [offer("replayed-sku", price="9.00")])
    assert replayed == IngestionResult(1, 0, 0, 0)
    assert run_state(database, replay_run) == ("COMPLETED", None)

    offers = current_offers(database)
    assert offers["replayed-sku"] == "9.00"
    # Replay never expires unrelated SKUs and never rewrites the newer snapshot's price.
    assert offers["sku-0"] == "14.00"
    assert len(offers) == 11


def test_completed_partial_replay_does_not_supersede_older_snapshot(
    database: DatabaseFixture,
) -> None:
    """A completed DLQ_REPLAY is not a snapshot and must not fence a full snapshot."""
    database.repository.ingest_batch(database.repository.create_sync_run(STORE), snapshot())

    older_run = database.repository.create_sync_run(STORE)
    replay_run = database.repository.create_sync_run(STORE, run_type="DLQ_REPLAY")
    replayed = database.repository.ingest_batch(replay_run, [offer("replay-only", price="9.00")])
    assert replayed == IngestionResult(1, 0, 0, 0)
    assert run_state(database, replay_run) == ("COMPLETED", None)

    # The full snapshot started first but applies last; the partial replay must not retire it.
    result = database.repository.ingest_batch(older_run, snapshot())
    assert result.quarantined is False
    assert result.vanished_offers == 1
    assert run_state(database, older_run) == ("COMPLETED", None)
    assert current_offers(database) == {f"sku-{index}": "10.00" for index in range(10)}
