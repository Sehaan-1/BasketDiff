import os
from collections.abc import Iterator
from decimal import Decimal
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg import sql
from psycopg.types.json import Jsonb

from basketdiff.adapters import SupermarketCSVAdapter
from basketdiff.db import (
    CatalogRepository,
    apply_migrations,
)
from basketdiff.db.repository import IngestionResult
from basketdiff.db.schema_gaps import find_schema_gaps
from basketdiff.resolution import EntityResolver
from basketdiff.schemas import DeadLetterRecord, RawPartnerItem, StoreOffer
from basketdiff.units import normalize_quantity

DATABASE_URL = os.environ.get("DATABASE_URL")
pytestmark = pytest.mark.skipif(not DATABASE_URL, reason="DATABASE_URL is not configured")


class DatabaseFixture:
    def __init__(self, connection: psycopg.Connection[tuple[Any, ...]], schema: str) -> None:
        self.connection = connection
        self.schema = schema
        self.repository = CatalogRepository(connection)

    def create_repository(
        self,
    ) -> tuple[CatalogRepository, psycopg.Connection[tuple[Any, ...]]]:
        connection = psycopg.connect(DATABASE_URL or "", connect_timeout=5, autocommit=True)
        connection.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(self.schema)))
        return CatalogRepository(connection), connection


@pytest.fixture
def database() -> Iterator[DatabaseFixture]:
    if not DATABASE_URL:
        pytest.skip("DATABASE_URL is not configured")
    schema = f"basketdiff_test_{uuid4().hex}"
    with psycopg.connect(DATABASE_URL, connect_timeout=5, autocommit=True) as connection:
        connection.execute("CREATE EXTENSION IF NOT EXISTS pg_trgm WITH SCHEMA public")
        connection.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        connection.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(schema)))
        applied = apply_migrations(connection)
        assert applied == (
            "0001_initial.sql",
            "0002_hybrid_entity_resolution.sql",
            "0003_feed_safety_and_offer_analytics.sql",
            "0004_api_cli_and_dlq_replay.sql",
            "0005_product_history_index.sql",
            "0006_sync_run_ordering.sql",
            "0007_canonical_product_staging.sql",
            "0008_dlq_corrections.sql",
        )
        yield DatabaseFixture(connection, schema)
        connection.execute("SET search_path TO public")
        connection.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))


def make_offer(*, price: str = "45.00", quantity: str = "500 g", sku: str = "sku-1") -> StoreOffer:
    return StoreOffer(
        store="store-a",
        sku=sku,
        title="Amul Milk",
        price=Decimal(price),
        quantity=normalize_quantity(quantity),
    )


def make_item(
    *,
    sku: str = "milk-1",
    title: str = "Amul Taaza Toned Milk 500 ml",
    quantity: str | None = "500 ml",
    gtin: str | None = None,
) -> RawPartnerItem:
    return RawPartnerItem(
        store="store-a",
        sku=sku,
        title=title,
        quantity_text=quantity,
        gtin=gtin,
        attributes={"brand": "Amul"},
    )


def insert_product(
    database: DatabaseFixture,
    product_id: str,
    name: str,
    *,
    brand: str = "Amul",
    gtin: str | None = None,
    quantity: str | None = "500 ml",
    category: str | None = None,
    allergens: tuple[str, ...] = (),
    dietary_tags: tuple[str, ...] = (),
    allergens_complete: bool = False,
    dietary_tags_complete: bool = False,
) -> None:
    parsed = normalize_quantity(quantity) if quantity else None
    database.connection.execute(
        """
        INSERT INTO canonical_products (
            product_id, name, brand, gtin, base_qty, base_unit, category,
            allergens, dietary_tags, allergens_complete, dietary_tags_complete
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """,
        (
            product_id,
            name,
            brand,
            gtin,
            parsed.amount if parsed is not None else None,
            parsed.unit if parsed is not None else None,
            category,
            Jsonb(list(allergens)),
            Jsonb(list(dietary_tags)),
            allergens_complete,
            dietary_tags_complete,
        ),
    )


def current_rows(database: DatabaseFixture) -> list[tuple[object, ...]]:
    return database.connection.execute(
        """
        SELECT price::text, base_qty::text, is_current, valid_from, valid_to
        FROM store_offers_scd2
        ORDER BY valid_from
        """
    ).fetchall()


def test_applied_migrations_are_idempotent(database: DatabaseFixture) -> None:
    assert apply_migrations(database.connection) == ()


def test_product_history_index_matches_query_order(database: DatabaseFixture) -> None:
    index_definition = database.connection.execute(
        """
        SELECT indexdef
        FROM pg_indexes
        WHERE schemaname = current_schema()
          AND indexname = 'store_offers_product_history_lookup'
        """
    ).fetchone()

    assert index_definition is not None
    assert index_definition[0].endswith("(product_id, valid_from DESC, offer_version_id DESC)")


def test_repository_rejects_ambient_transactions(database: DatabaseFixture) -> None:
    with database.connection.transaction():
        with pytest.raises(RuntimeError, match="idle connection"):
            database.repository.create_sync_run("store-a")


def test_csv_adapter_dead_letters_are_written_to_postgres(database: DatabaseFixture) -> None:
    run_id = database.repository.create_sync_run("supermarket-a")
    fixture = Path(__file__).parents[1] / "fixtures" / "supermarket_dirty.csv"
    adapter = SupermarketCSVAdapter(
        fixture,
        store="supermarket-a",
        sync_run_id=run_id,
        dead_letter_sink=database.repository,
    )

    assert len(list(adapter.fetch_stream())) == 1
    rows = database.connection.execute(
        """
        SELECT error_code, count(*)
        FROM dlq_items
        WHERE sync_run_id = %s
        GROUP BY error_code
        ORDER BY error_code
        """,
        (run_id,),
    ).fetchall()
    assert dict(rows) == {
        "csv_invalid_utf8": 1,
        "decimal_parsing": 1,
        "decimal_type": 1,
        "value_error": 1,
    }


def test_dead_letter_sink_persists_exact_validation_error_code(database: DatabaseFixture) -> None:
    run_id = database.repository.create_sync_run("store-a")
    database.repository.write_many(
        [
            DeadLetterRecord(
                sync_run_id=run_id,
                store="store-a",
                sku="sku-bad",
                raw_payload={"sku": "sku-bad", "price": "not-a-price"},
                error_code="decimal_parsing",
                error_message="price: Input should be a valid decimal",
            )
        ]
    )
    row = database.connection.execute(
        "SELECT sku, raw_payload, error_code FROM dlq_items WHERE sync_run_id = %s",
        (run_id,),
    ).fetchone()
    assert row == ("sku-bad", {"sku": "sku-bad", "price": "not-a-price"}, "decimal_parsing")


def test_identical_rerun_adds_no_history_version(database: DatabaseFixture) -> None:
    first_run = database.repository.create_sync_run("store-a")
    first = database.repository.ingest_batch(first_run, [make_offer()])
    assert first == IngestionResult(1, 0, 0, 0)

    second_run = database.repository.create_sync_run("store-a")
    second = database.repository.ingest_batch(second_run, [make_offer(price="45.0")])
    assert second == IngestionResult(0, 0, 1, 0)
    rows = current_rows(database)
    assert len(rows) == 1
    assert rows[0][2] is True


@pytest.mark.parametrize(
    ("new_price", "new_quantity"),
    [("46.00", "500 g"), ("45.00", "425 g")],
)
def test_price_or_quantity_change_closes_one_version_and_opens_one(
    database: DatabaseFixture,
    new_price: str,
    new_quantity: str,
) -> None:
    first_run = database.repository.create_sync_run("store-a")
    database.repository.ingest_batch(first_run, [make_offer()])

    second_run = database.repository.create_sync_run("store-a")
    changed = database.repository.ingest_batch(
        second_run,
        [make_offer(price=new_price, quantity=new_quantity)],
    )
    assert changed == IngestionResult(0, 1, 0, 0)
    rows = current_rows(database)
    assert len(rows) == 2
    assert rows[0][2] is False
    assert rows[1][2] is True
    assert rows[0][4] == rows[1][3]


def test_gap_observations_are_captured_and_counted(database: DatabaseFixture) -> None:
    run_id = database.repository.create_sync_run("store-a")
    gaps = find_schema_gaps(
        "store-a",
        {"name": "Milk", "partner_rank": 4},
        {"name"},
    )
    result = database.repository.ingest_batch(run_id, [make_offer()], gaps)
    assert result.schema_gaps_recorded == 1
    row = database.connection.execute(
        """
        SELECT field_path, inferred_type, sample_value, seen_count
        FROM schema_gaps WHERE store = 'store-a'
        """
    ).fetchone()
    assert row == ("partner_rank", "integer", 4, 1)

    repeated_run = database.repository.create_sync_run("store-a")
    repeated_gap = find_schema_gaps(
        "store-a",
        {"name": "Milk", "partner_rank": 5},
        {"name"},
    )
    database.repository.ingest_batch(repeated_run, [], repeated_gap)
    updated_row = database.connection.execute(
        """
        SELECT sample_value, seen_count FROM schema_gaps
        WHERE store = 'store-a' AND field_path = 'partner_rank'
        """
    ).fetchone()
    assert updated_row == (5, 2)


def test_failure_rolls_back_offer_writes_and_marks_run_failed(database: DatabaseFixture) -> None:
    run_id = database.repository.create_sync_run("store-a")
    batch = [make_offer(sku="sku-1"), make_offer(sku="sku-2")]
    batch[1] = batch[1].model_copy(update={"product_id": "missing-product"})

    with pytest.raises(psycopg.errors.ForeignKeyViolation):
        database.repository.ingest_batch(run_id, batch)

    assert current_rows(database) == []
    status = database.connection.execute(
        "SELECT status FROM sync_runs WHERE id = %s", (run_id,)
    ).fetchone()
    assert status == ("FAILED",)


def test_same_sku_concurrent_batches_keep_one_current_version(database: DatabaseFixture) -> None:
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    from basketdiff.db.repository import StaleSyncRunError

    barrier = Barrier(2)

    def write_identical_offer() -> IngestionResult | StaleSyncRunError:
        repository, connection = database.create_repository()
        try:
            run_id: UUID = repository.create_sync_run("store-a")
            barrier.wait(timeout=10)
            return repository.ingest_batch(run_id, [make_offer()])
        except StaleSyncRunError as error:
            # Overlapping snapshots for one store commit in start order; the older run may
            # arrive second and is refused instead of rewriting the already-applied snapshot.
            return error
        finally:
            connection.close()

    with ThreadPoolExecutor(max_workers=2) as pool:
        outcomes = list(pool.map(lambda _: write_identical_offer(), range(2)))

    results = [outcome for outcome in outcomes if isinstance(outcome, IngestionResult)]
    refusals = [outcome for outcome in outcomes if isinstance(outcome, StaleSyncRunError)]
    assert len(results) + len(refusals) == 2
    assert sum(result.new_offers for result in results) == 1
    assert len(current_rows(database)) == 1
    assert database.connection.execute(
        "SELECT count(*) FROM sync_runs WHERE status = 'SUPERSEDED'"
    ).fetchone() == (len(refusals),)
    for refusal in refusals:
        assert database.connection.execute(
            "SELECT status, superseded_by FROM sync_runs WHERE id = %s", (refusal.run_id,)
        ).fetchone() == ("SUPERSEDED", refusal.superseded_by)


def test_override_wins_over_gtin_and_persists(database: DatabaseFixture) -> None:
    insert_product(database, "gtin-target", "Amul Taaza Toned Milk", gtin="4006381333931")
    insert_product(database, "human-target", "Amul Gold Full Cream Milk")
    resolver = EntityResolver(database.connection)
    resolver.set_override("store-a", "milk-1", "human-target", "verified by catalog team")

    result = resolver.resolve(make_item(gtin="4006381333931"))
    assert result.decision == "OVERRIDE"
    assert result.product_id == "human-target"
    assert database.connection.execute(
        "SELECT reason FROM sku_match_overrides WHERE store = 'store-a' AND sku = 'milk-1'"
    ).fetchone() == ("verified by catalog team",)

    insert_product(database, "replacement-target", "Amul Special Milk")
    resolver.set_override("store-a", "milk-1", "replacement-target", "reviewed again")
    repeated = resolver.resolve(make_item(gtin="4006381333931"))
    assert repeated.decision == "OVERRIDE"
    assert repeated.product_id == "replacement-target"
    assert database.connection.execute(
        "SELECT reason FROM sku_match_overrides WHERE store = 'store-a' AND sku = 'milk-1'"
    ).fetchone() == ("reviewed again",)


def test_exact_gtin_short_circuits_fuzzy_resolution(database: DatabaseFixture) -> None:
    insert_product(database, "gtin-product", "Unrelated canonical name", gtin="4006381333931")
    result = EntityResolver(database.connection).resolve(make_item(gtin="4006381333931"))
    assert result.decision == "EXACT_GTIN"
    assert result.product_id == "gtin-product"
    assert result.confidence == 1.0


def test_fuzzy_match_auto_links_clear_candidate(database: DatabaseFixture) -> None:
    insert_product(database, "milk-product", "Amul Taaza Toned Milk 500 ml")
    result = EntityResolver(database.connection).resolve(make_item())
    assert result.decision == "AUTO_LINK"
    assert result.product_id == "milk-product"
    assert result.candidates[0].product_id == "milk-product"


def test_ambiguous_candidates_are_sent_to_review(database: DatabaseFixture) -> None:
    insert_product(database, "milk-a", "Amul Taaza Toned Milk 500 ml")
    insert_product(database, "milk-b", "Amul Taaza Toned Milk 500 ml")
    result = EntityResolver(database.connection).resolve(make_item())
    assert result.decision == "REVIEW"
    assert result.product_id is None
    assert result.reason == "top candidates are too close to distinguish"


def test_review_band_candidate_is_not_auto_linked(database: DatabaseFixture) -> None:
    insert_product(database, "milk-toned", "Amul Taaza Toned Milk 500 ml")
    item = make_item(title="Amul Taaza Full Cream Milk 500 ml")
    result = EntityResolver(database.connection).resolve(item)
    assert result.decision == "REVIEW"
    assert result.product_id is None
    assert 0.60 <= result.confidence < 0.85


def test_malformed_quantity_reviews_without_creating_product(database: DatabaseFixture) -> None:
    result = EntityResolver(database.connection).resolve(make_item(quantity="500 unknown"))
    assert result.decision == "REVIEW"
    assert result.product_id is None
    assert database.connection.execute("SELECT count(*) FROM canonical_products").fetchone() == (0,)


def test_unit_family_mismatch_creates_new_instead_of_linking(database: DatabaseFixture) -> None:
    insert_product(database, "mass-milk", "Amul Taaza Toned Milk 500 g", quantity="500 g")
    result = EntityResolver(database.connection).resolve(make_item())
    assert result.decision == "CREATE_NEW"
    assert result.product_id is not None
    stored = database.connection.execute(
        "SELECT base_qty::text, base_unit FROM canonical_products WHERE product_id = %s",
        (result.product_id,),
    ).fetchone()
    assert stored == ("500", "ml")


def test_override_rejects_nonexistent_target_without_partial_write(
    database: DatabaseFixture,
) -> None:
    resolver = EntityResolver(database.connection)
    with pytest.raises(psycopg.errors.ForeignKeyViolation):
        resolver.set_override("store-a", "milk-1", "missing-product")
    count = database.connection.execute("SELECT count(*) FROM sku_match_overrides").fetchone()
    assert count == (0,)


def test_concurrent_resolution_creates_one_product_for_source_sku(
    database: DatabaseFixture,
) -> None:
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    barrier = Barrier(2)

    def resolve_same_sku() -> tuple[str, str | None]:
        _, connection = database.create_repository()
        try:
            resolver = EntityResolver(connection)
            barrier.wait(timeout=10)
            result = resolver.resolve(make_item())
            return result.decision, result.product_id
        finally:
            connection.close()

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(lambda _: resolve_same_sku(), range(2)))

    assert sorted(decision for decision, _ in results) == ["AUTO_LINK", "CREATE_NEW"]
    product_ids = {product_id for _, product_id in results}
    assert len(product_ids) == 1
    assert database.connection.execute("SELECT count(*) FROM canonical_products").fetchone() == (1,)
