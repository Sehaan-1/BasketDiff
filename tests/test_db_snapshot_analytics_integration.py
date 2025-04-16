import os
from collections.abc import Iterator
from decimal import Decimal
from typing import Any
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql
from psycopg.types.json import Jsonb

from basketdiff.db import (
    CatalogRepository,
    apply_migrations,
    find_price_changes,
    find_shrinkflation,
    rank_substitutes,
)
from basketdiff.schemas import StoreOffer
from basketdiff.units import normalize_quantity

DATABASE_URL = os.environ.get("DATABASE_URL")
pytestmark = pytest.mark.skipif(not DATABASE_URL, reason="DATABASE_URL is not configured")


class DatabaseFixture:
    def __init__(self, connection: psycopg.Connection[tuple[Any, ...]]) -> None:
        self.connection = connection
        self.repository = CatalogRepository(connection)


@pytest.fixture
def database() -> Iterator[DatabaseFixture]:
    if not DATABASE_URL:
        pytest.skip("DATABASE_URL is not configured")
    schema = f"basketdiff_snapshot_analytics_{uuid4().hex}"
    with psycopg.connect(DATABASE_URL, connect_timeout=5, autocommit=True) as connection:
        connection.execute("CREATE EXTENSION IF NOT EXISTS pg_trgm WITH SCHEMA public")
        connection.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        connection.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(schema)))
        assert apply_migrations(connection) == (
            "0001_initial.sql",
            "0002_hybrid_entity_resolution.sql",
            "0003_feed_safety_and_offer_analytics.sql",
            "0004_api_cli_and_dlq_replay.sql",
            "0005_product_history_index.sql",
            "0006_sync_run_ordering.sql",
            "0007_canonical_product_staging.sql",
            "0008_dlq_corrections.sql",
        )
        yield DatabaseFixture(connection)
        connection.execute("SET search_path TO public")
        connection.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))


def make_offer(*, price: str = "45.00", sku: str = "sku-1") -> StoreOffer:
    return StoreOffer(
        store="store-a",
        sku=sku,
        title="Amul Milk",
        price=Decimal(price),
        quantity=normalize_quantity("500 g"),
    )


def insert_product(
    database: DatabaseFixture,
    product_id: str,
    name: str,
    *,
    category: str | None = None,
    quantity: str | None = "500 g",
    allergens: tuple[str, ...] = (),
    dietary_tags: tuple[str, ...] = (),
    allergens_complete: bool = False,
    dietary_tags_complete: bool = False,
) -> None:
    parsed = normalize_quantity(quantity) if quantity else None
    database.connection.execute(
        """
        INSERT INTO canonical_products (
            product_id, name, category, base_qty, base_unit,
            allergens, dietary_tags, allergens_complete, dietary_tags_complete
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
        """,
        (
            product_id,
            name,
            category,
            parsed.amount if parsed is not None else None,
            parsed.unit if parsed is not None else None,
            Jsonb(list(allergens)),
            Jsonb(list(dietary_tags)),
            allergens_complete,
            dietary_tags_complete,
        ),
    )


def test_truncated_snapshot_is_quarantined_then_applied_only_after_approval(
    database: DatabaseFixture,
) -> None:
    initial_run = database.repository.create_sync_run("store-a")
    initial_offers = [make_offer(sku=f"sku-{index}") for index in range(10)]
    initial = database.repository.ingest_batch(initial_run, initial_offers)
    assert initial.new_offers == 10
    before = database.connection.execute(
        "SELECT sku, offer_version_id, is_current FROM store_offers_scd2 ORDER BY sku"
    ).fetchall()

    truncated_run = database.repository.create_sync_run("store-a")
    truncated = database.repository.ingest_batch(
        truncated_run,
        [make_offer(sku=f"sku-{index}") for index in range(6)],
    )
    assert truncated.quarantined is True
    assert truncated.quarantine_reasons == ("vanished_skus",)
    assert truncated.quality_metrics is not None
    assert truncated.quality_metrics.vanished_pct == Decimal("40")
    assert database.connection.execute(
        "SELECT status, completed_at FROM sync_runs WHERE id = %s", (truncated_run,)
    ).fetchone() == ("QUARANTINED", None)
    assert (
        database.connection.execute(
            "SELECT sku, offer_version_id, is_current FROM store_offers_scd2 ORDER BY sku"
        ).fetchall()
        == before
    )
    assert database.connection.execute(
        "SELECT count(*) FROM sync_run_offer_staging WHERE sync_run_id = %s",
        (truncated_run,),
    ).fetchone() == (6,)
    with pytest.raises(ValueError, match="awaiting approval"):
        database.repository.create_sync_run("store-a")

    approved = database.repository.approve_quarantined_run(truncated_run)
    assert approved.new_offers == 0
    assert approved.unchanged_offers == 6
    assert approved.vanished_offers == 4
    assert database.connection.execute(
        "SELECT count(*) FROM store_offers_scd2 WHERE is_current"
    ).fetchone() == (6,)
    assert database.connection.execute(
        "SELECT status, approved_at IS NOT NULL FROM sync_runs WHERE id = %s",
        (truncated_run,),
    ).fetchone() == ("COMPLETED", True)
    assert database.connection.execute(
        "SELECT count(*) FROM sync_run_offer_staging WHERE sync_run_id = %s",
        (truncated_run,),
    ).fetchone() == (0,)
    assert database.repository.approve_quarantined_run(truncated_run) == approved


def test_zero_price_and_over_three_x_spike_thresholds_quarantine(
    database: DatabaseFixture,
) -> None:
    zero_run = database.repository.create_sync_run("store-a")
    zero = database.repository.ingest_batch(
        zero_run,
        [StoreOffer(store="store-a", sku="zero", title="Zero price", price=Decimal("0"))],
    )
    assert zero.quarantined is True
    assert zero.quarantine_reasons == ("zero_price_offers",)


def test_price_spike_is_strictly_greater_than_three_times_old_price(
    database: DatabaseFixture,
) -> None:
    first = database.repository.create_sync_run("store-a")
    database.repository.ingest_batch(first, [make_offer(price="10.00")])
    exactly_three = database.repository.create_sync_run("store-a")
    accepted = database.repository.ingest_batch(exactly_three, [make_offer(price="30.00")])
    assert accepted.quarantined is False
    greater_than_three = database.repository.create_sync_run("store-a")
    quarantined = database.repository.ingest_batch(greater_than_three, [make_offer(price="90.01")])
    assert quarantined.quarantined is True
    assert quarantined.quarantine_reasons == ("price_spikes_over_3x",)


def test_shrinkflation_query_reports_exact_decimal_unit_price_increase(
    database: DatabaseFixture,
) -> None:
    first = database.repository.create_sync_run("store-a")
    database.repository.ingest_batch(
        first,
        [
            StoreOffer(
                store="store-a",
                sku="chips",
                product_id=None,
                title="Chips",
                price=Decimal("100"),
                quantity=normalize_quantity("500 g"),
            )
        ],
    )
    second = database.repository.create_sync_run("store-a")
    database.repository.ingest_batch(
        second,
        [
            StoreOffer(
                store="store-a",
                sku="chips",
                product_id=None,
                title="Chips",
                price=Decimal("100"),
                quantity=normalize_quantity("425 g"),
            )
        ],
    )

    events = find_shrinkflation(database.connection, store="store-a")
    assert len(events) == 1
    event = events[0]
    assert event.previous_quantity == Decimal("500")
    assert event.current_quantity == Decimal("425")
    assert event.effective_unit_price_increase_pct.quantize(Decimal("0.1")) == Decimal("17.6")


def test_price_change_query_reports_increases_and_drops(database: DatabaseFixture) -> None:
    def offer(sku: str, price: str, *, title: str = "Chips") -> StoreOffer:
        return StoreOffer(
            store="store-a",
            sku=sku,
            title=title,
            price=Decimal(price),
            quantity=normalize_quantity("500 g"),
        )

    first = database.repository.create_sync_run("store-a")
    database.repository.ingest_batch(
        first,
        [offer("up", "100"), offer("down", "50"), offer("flat", "10")],
    )
    second = database.repository.create_sync_run("store-a")
    database.repository.ingest_batch(
        second,
        [
            offer("up", "110"),
            offer("down", "40"),
            offer("flat", "10", title="Chips (new listing)"),
        ],
    )

    events = find_price_changes(database.connection, store="store-a")
    assert {event.sku for event in events} == {"up", "down"}

    increase = next(event for event in events if event.sku == "up")
    assert increase.direction == "increase"
    assert increase.previous_price == Decimal("100")
    assert increase.current_price == Decimal("110")
    assert increase.price_change == Decimal("10")
    assert increase.price_change_pct == Decimal("10")

    decrease = next(event for event in events if event.sku == "down")
    assert decrease.direction == "decrease"
    assert decrease.price_change_pct == Decimal("-20")

    drops_only = find_price_changes(database.connection, store="store-a", direction="decrease")
    assert [event.sku for event in drops_only] == ["down"]


def test_substitute_ranker_fails_closed_on_excluded_and_unknown_tags(
    database: DatabaseFixture,
) -> None:
    insert_product(
        database,
        "snack-target",
        "Original snack",
        category="Snacks",
        quantity="200 g",
        allergens=("en:gluten",),
        allergens_complete=True,
        dietary_tags_complete=True,
    )
    insert_product(
        database,
        "safe-snack",
        "Safe snack",
        category="Snacks",
        quantity="200 g",
        allergens_complete=True,
        dietary_tags_complete=True,
    )
    insert_product(
        database,
        "peanut-snack",
        "Peanut snack",
        category="Snacks",
        quantity="200 g",
        allergens=("en:peanuts",),
        allergens_complete=True,
        dietary_tags_complete=True,
    )
    insert_product(
        database,
        "vegan-snack",
        "Vegan snack",
        category="Snacks",
        quantity="200 g",
        allergens_complete=True,
        dietary_tags=("vegan",),
        dietary_tags_complete=True,
    )
    insert_product(
        database,
        "unknown-snack",
        "Unknown snack metadata",
        category="Snacks",
        quantity="200 g",
    )
    insert_product(
        database,
        "other-category",
        "Cheap bread",
        category="Bakery",
        quantity="200 g",
        allergens_complete=True,
        dietary_tags_complete=True,
    )
    run_id = database.repository.create_sync_run("store-a")
    offers = [
        StoreOffer(
            store="store-a",
            sku="target",
            product_id="snack-target",
            title="Original snack",
            price=Decimal("2"),
            quantity=normalize_quantity("200 g"),
            in_stock=False,
        ),
        StoreOffer(
            store="store-a",
            sku="safe",
            product_id="safe-snack",
            title="Safe snack",
            price=Decimal("3"),
            quantity=normalize_quantity("200 g"),
        ),
        StoreOffer(
            store="store-a",
            sku="peanut",
            product_id="peanut-snack",
            title="Peanut snack",
            price=Decimal("1"),
            quantity=normalize_quantity("200 g"),
        ),
        StoreOffer(
            store="store-a",
            sku="vegan",
            product_id="vegan-snack",
            title="Vegan snack",
            price=Decimal("1.5"),
            quantity=normalize_quantity("200 g"),
        ),
        StoreOffer(
            store="store-a",
            sku="unknown",
            product_id="unknown-snack",
            title="Unknown snack metadata",
            price=Decimal("0.5"),
            quantity=normalize_quantity("200 g"),
        ),
        StoreOffer(
            store="store-a",
            sku="bread",
            product_id="other-category",
            title="Cheap bread",
            price=Decimal("0.1"),
            quantity=normalize_quantity("200 g"),
        ),
    ]
    database.repository.ingest_batch(run_id, offers)

    ranked = rank_substitutes(
        database.connection,
        "store-a",
        "target",
        excluded_allergens=("peanuts",),
        excluded_dietary_tags=("vegan",),
    )
    assert [candidate.sku for candidate in ranked] == ["safe"]
    assert ranked[0].price_per_100_base == Decimal("1.5")
    assert ranked[0].rank == 1

    first_page = rank_substitutes(database.connection, "store-a", "target", limit=2)
    second_page = rank_substitutes(database.connection, "store-a", "target", limit=2, offset=2)
    assert [candidate.sku for candidate in first_page] == ["unknown", "peanut"]
    assert [candidate.rank for candidate in first_page] == [1, 2]
    assert [candidate.sku for candidate in second_page] == ["vegan", "safe"]
    assert [candidate.rank for candidate in second_page] == [3, 4]

    with pytest.raises(ValueError, match="limit must be between 1 and 500"):
        rank_substitutes(database.connection, "store-a", "target", limit=501)


def test_substitute_ranker_requires_current_out_of_stock_source(
    database: DatabaseFixture,
) -> None:
    insert_product(database, "in-stock-product", "In-stock product", category="Snacks")
    run_id = database.repository.create_sync_run("store-a")
    database.repository.ingest_batch(
        run_id,
        [
            StoreOffer(
                store="store-a",
                sku="in-stock",
                product_id="in-stock-product",
                title="In-stock product",
                price=Decimal("1"),
                quantity=normalize_quantity("100 g"),
            )
        ],
    )
    with pytest.raises(ValueError, match="not OUT_OF_STOCK"):
        rank_substitutes(database.connection, "store-a", "in-stock")
