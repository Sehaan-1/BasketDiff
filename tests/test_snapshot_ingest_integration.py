"""Regression checks for atomic canonical-product writes in snapshot ingestion.

A CREATE_NEW decision must not outlive the snapshot that discovered it: products land in
the canonical catalog only when the snapshot's offers are applied, or when a quarantined
snapshot is explicitly approved. Failed or unapproved feeds must never influence entity
resolution.
"""

import csv
import os
from collections.abc import Iterator
from decimal import Decimal
from pathlib import Path
from typing import Any
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql

from basketdiff.cli import ingest_csv_snapshot
from basketdiff.db import CatalogRepository, apply_migrations
from basketdiff.resolution import EntityResolver
from basketdiff.schemas import RawPartnerItem, StoreOffer

DATABASE_URL = os.environ.get("DATABASE_URL")
pytestmark = pytest.mark.skipif(not DATABASE_URL, reason="DATABASE_URL is not configured")

FEED_COLUMNS = ("sku", "title", "price", "quantity_text", "gtin", "brand")


class DatabaseFixture:
    def __init__(self, connection: psycopg.Connection[tuple[Any, ...]]) -> None:
        self.connection = connection
        self.repository = CatalogRepository(connection)


@pytest.fixture
def database() -> Iterator[DatabaseFixture]:
    if not DATABASE_URL:
        pytest.skip("DATABASE_URL is not configured")
    schema = f"basketdiff_snapshot_ingest_{uuid4().hex}"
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


def write_feed(path: Path, rows: list[dict[str, str]]) -> Path:
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=FEED_COLUMNS)
        writer.writeheader()
        for row in rows:
            writer.writerow({column: row.get(column, "") for column in FEED_COLUMNS})
    return path


def count_rows(database: DatabaseFixture, table: str) -> int:
    row = database.connection.execute(
        sql.SQL("SELECT count(*) FROM {}").format(sql.Identifier(table))
    ).fetchone()
    assert row is not None
    return int(row[0])


def seed_baseline_offers(database: DatabaseFixture, total: int = 10) -> None:
    run_id = database.repository.create_sync_run("store-a")
    result = database.repository.ingest_batch(
        run_id,
        [
            StoreOffer(
                store="store-a",
                sku=f"sku-{index}",
                title=f"Baseline Product {index}",
                price=Decimal("10.00"),
            )
            for index in range(total)
        ],
    )
    assert result.new_offers == total


def test_failed_snapshot_leaves_no_canonical_products_behind(
    database: DatabaseFixture, tmp_path: Path
) -> None:
    """A later bad row must not orphan products created for earlier rows of the run."""
    feed = write_feed(
        tmp_path / "feed.csv",
        [
            {
                "sku": "milk-1",
                "title": "Amul Taaza Toned Milk 500 ml",
                "price": "45.00",
                "quantity_text": "500 ml",
                "brand": "Amul",
            },
            {
                "sku": "milk-2",
                "title": "Amul Gold Milk 500 ml",
                "price": "55.00",
                "quantity_text": "500 unknown",
                "brand": "Amul",
            },
        ],
    )

    with pytest.raises(ValueError, match="invalid quantity for SKU 'milk-2'"):
        ingest_csv_snapshot(database.connection, "store-a", feed)

    assert count_rows(database, "canonical_products") == 0
    assert count_rows(database, "canonical_product_staging") == 0
    assert count_rows(database, "store_offers_scd2") == 0
    assert database.connection.execute("SELECT status FROM sync_runs").fetchone() == ("FAILED",)


def test_failed_ingest_after_resolution_rolls_back_staged_products(
    database: DatabaseFixture, tmp_path: Path
) -> None:
    """Products resolved before a batch-level failure roll back with the snapshot write."""
    feed = write_feed(
        tmp_path / "feed.csv",
        [
            {
                "sku": "dup-sku",
                "title": "Amul Taaza Toned Milk 500 ml",
                "price": "45.00",
                "quantity_text": "500 ml",
            },
            {
                "sku": "dup-sku",
                "title": "Britannia Cheese Slices 200 g",
                "price": "85.00",
                "quantity_text": "200 g",
            },
        ],
    )

    with pytest.raises(ValueError, match="duplicate offer key"):
        ingest_csv_snapshot(database.connection, "store-a", feed)

    assert count_rows(database, "canonical_products") == 0
    assert count_rows(database, "canonical_product_staging") == 0
    assert count_rows(database, "store_offers_scd2") == 0
    assert database.connection.execute("SELECT status FROM sync_runs").fetchone() == ("FAILED",)


def test_quarantined_snapshot_promotes_new_products_only_after_approval(
    database: DatabaseFixture, tmp_path: Path
) -> None:
    seed_baseline_offers(database)
    feed = write_feed(
        tmp_path / "feed.csv",
        [
            {
                "sku": "untrusted-1",
                "title": "Untrusted Novel Product 500 g",
                "price": "12.00",
                "quantity_text": "500 g",
                "brand": "Untrusted",
            }
        ],
    )

    run_id, result = ingest_csv_snapshot(database.connection, "store-a", feed)

    assert result.quarantined is True
    assert result.quarantine_reasons == ("vanished_skus",)
    assert database.connection.execute(
        "SELECT status FROM sync_runs WHERE id = %s", (run_id,)
    ).fetchone() == ("QUARANTINED",)
    staged = database.connection.execute(
        "SELECT product_id, name FROM canonical_product_staging WHERE sync_run_id = %s",
        (run_id,),
    ).fetchone()
    assert staged is not None
    assert staged[1] == "Untrusted Novel Product 500 g"
    staged_product_id = staged[0]
    assert count_rows(database, "canonical_products") == 0
    assert count_rows(database, "store_offers_scd2") == 10
    assert count_rows(database, "sync_run_offer_staging") == 1

    # While unapproved, the untrusted feed's product must not influence entity matching.
    database.connection.execute("BEGIN")
    try:
        observer = EntityResolver(database.connection)
        seen = observer.resolve_in_transaction(
            RawPartnerItem(
                store="store-b",
                sku="watch-1",
                title="Untrusted Novel Product 500 g",
                quantity_text="500 g",
                attributes={"brand": "Untrusted"},
            )
        )
    finally:
        database.connection.execute("ROLLBACK")
    assert seen.decision == "CREATE_NEW"
    assert seen.product_id != staged_product_id

    approved = database.repository.approve_quarantined_run(run_id)

    assert approved.vanished_offers == 10
    assert database.connection.execute(
        "SELECT status, approved_at IS NOT NULL FROM sync_runs WHERE id = %s", (run_id,)
    ).fetchone() == ("COMPLETED", True)
    assert database.connection.execute(
        "SELECT product_id, name FROM canonical_products"
    ).fetchall() == [(staged_product_id, "Untrusted Novel Product 500 g")]
    assert count_rows(database, "canonical_product_staging") == 0
    assert database.connection.execute(
        "SELECT product_id FROM store_offers_scd2 WHERE sku = 'untrusted-1' AND is_current"
    ).fetchone() == (staged_product_id,)
    assert database.repository.approve_quarantined_run(run_id) == approved


def test_new_products_are_created_with_the_applied_snapshot(
    database: DatabaseFixture, tmp_path: Path
) -> None:
    feed = write_feed(
        tmp_path / "feed.csv",
        [
            {
                "sku": "milk-1",
                "title": "Amul Taaza Toned Milk 500 ml",
                "price": "45.00",
                "quantity_text": "500 ml",
                "brand": "Amul",
            },
            {
                "sku": "bread-1",
                "title": "Britannia Whole Wheat Bread 400 g",
                "price": "35.00",
                "quantity_text": "400 g",
                "brand": "Britannia",
            },
        ],
    )

    run_id, result = ingest_csv_snapshot(database.connection, "store-a", feed)

    assert result.quarantined is False
    assert result.new_offers == 2
    assert count_rows(database, "canonical_products") == 2
    assert count_rows(database, "canonical_product_staging") == 0
    linked = database.connection.execute(
        """
        SELECT offer.sku, offer.product_id = product.product_id
        FROM store_offers_scd2 AS offer
        JOIN canonical_products AS product ON product.product_id = offer.product_id
        WHERE offer.is_current
        ORDER BY offer.sku
        """
    ).fetchall()
    assert linked == [("bread-1", True), ("milk-1", True)]
    assert database.connection.execute(
        "SELECT status FROM sync_runs WHERE id = %s", (run_id,)
    ).fetchone() == ("COMPLETED",)


def test_snapshot_rows_link_to_products_staged_by_earlier_rows(
    database: DatabaseFixture, tmp_path: Path
) -> None:
    feed = write_feed(
        tmp_path / "feed.csv",
        [
            {
                "sku": "milk-1",
                "title": "Amul Taaza Toned Milk 500 ml",
                "price": "45.00",
                "quantity_text": "500 ml",
                "brand": "Amul",
            },
            {
                "sku": "milk-2",
                "title": "Amul Taaza Toned Milk 500 ml",
                "price": "46.00",
                "quantity_text": "500 ml",
                "brand": "Amul",
            },
        ],
    )

    _, result = ingest_csv_snapshot(database.connection, "store-a", feed)

    assert result.new_offers == 2
    assert count_rows(database, "canonical_products") == 1
    product_ids = {
        row[0]
        for row in database.connection.execute(
            "SELECT product_id FROM store_offers_scd2 WHERE is_current"
        ).fetchall()
    }
    assert len(product_ids) == 1
    assert None not in product_ids


def test_snapshot_rows_share_staged_products_by_gtin(
    database: DatabaseFixture, tmp_path: Path
) -> None:
    feed = write_feed(
        tmp_path / "feed.csv",
        [
            {
                "sku": "milk-1",
                "title": "Amul Taaza Toned Milk 500 ml",
                "price": "45.00",
                "quantity_text": "500 ml",
                "gtin": "4006381333931",
            },
            {
                "sku": "milk-2",
                "title": "Amul Taaza Toned Milk 500 ml Twin Pack",
                "price": "85.00",
                "quantity_text": "500 ml",
                "gtin": "4006381333931",
            },
        ],
    )

    _, result = ingest_csv_snapshot(database.connection, "store-a", feed)

    assert result.new_offers == 2
    rows = database.connection.execute("SELECT product_id FROM canonical_products").fetchall()
    assert len(rows) == 1
    staged_id = rows[0][0]
    assert database.connection.execute(
        "SELECT count(*) FROM store_offers_scd2 WHERE product_id = %s AND is_current",
        (staged_id,),
    ).fetchone() == (2,)


def test_approval_remaps_staged_gtin_onto_the_live_product(
    database: DatabaseFixture, tmp_path: Path
) -> None:
    """Approval must survive another store having created the same GTIN meanwhile."""
    seed_baseline_offers(database)
    feed = write_feed(
        tmp_path / "feed.csv",
        [
            {
                "sku": "untrusted-1",
                "title": "Untrusted Novel Product 500 g",
                "price": "12.00",
                "quantity_text": "500 g",
                "gtin": "4006381333931",
            }
        ],
    )
    run_id, result = ingest_csv_snapshot(database.connection, "store-a", feed)
    assert result.quarantined is True

    database.connection.execute(
        """
        INSERT INTO canonical_products (product_id, name, gtin)
        VALUES ('live-product', 'Live Canonical Product', '4006381333931')
        """
    )

    approved = database.repository.approve_quarantined_run(run_id)

    assert approved.new_offers == 1
    assert database.connection.execute(
        "SELECT product_id FROM store_offers_scd2 WHERE sku = 'untrusted-1' AND is_current"
    ).fetchone() == ("live-product",)
    assert database.connection.execute("SELECT product_id FROM canonical_products").fetchall() == [
        ("live-product",)
    ]
    assert count_rows(database, "canonical_product_staging") == 0
