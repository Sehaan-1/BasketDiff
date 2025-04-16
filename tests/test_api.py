"""FastAPI route and response-contract tests."""

from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from decimal import Decimal
from types import SimpleNamespace
from typing import Any

import psycopg
import pytest
from fastapi.testclient import TestClient
from psycopg.pq import TransactionStatus

import basketdiff.api as api_module
from basketdiff.api import app, create_app
from basketdiff.db.analytics_models import (
    PriceChangeEvent,
    ProductOffer,
    ShrinkflationEvent,
    SubstituteCandidate,
)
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
from basketdiff.errors import SourceOfferNotFoundError, SourceOfferNotOutOfStockError

CHANGED_AT = datetime(2026, 1, 2, 8, 30, tzinfo=UTC)


def test_api_exposes_required_read_endpoints() -> None:
    paths = set(app.openapi()["paths"])
    assert paths == {
        "/products/{id}/history",
        "/products/{id}/offers",
        "/alerts/shrinkflation",
        "/alerts/price-changes",
        "/substitutes/{sku}",
        "/schema-gaps",
        "/schema-gaps/report",
        "/health/freshness",
    }
    assert all(app.openapi()["paths"][path]["get"]["responses"] for path in paths)


def test_substitute_endpoint_exposes_bounded_pagination() -> None:
    operation = app.openapi()["paths"]["/substitutes/{sku}"]["get"]
    parameters = {parameter["name"]: parameter for parameter in operation["parameters"]}

    assert parameters["limit"]["schema"]["default"] == 100
    assert parameters["limit"]["schema"]["maximum"] == 500
    assert parameters["offset"]["schema"]["default"] == 0
    assert parameters["offset"]["schema"]["minimum"] == 0


def test_api_runs_migrations_at_startup_and_uses_read_only_requests(monkeypatch) -> None:
    connection_calls: list[tuple[str | None, bool]] = []
    migration_calls: list[object] = []

    class FakeConnection:
        info = SimpleNamespace(transaction_status=TransactionStatus.IDLE)

        def execute(self, *_args: Any, **_kwargs: Any) -> SimpleNamespace:
            return SimpleNamespace(fetchall=lambda: [])

    @contextmanager
    def fake_connect_database(database_url: str | None = None, *, read_only: bool = False):
        connection_calls.append((database_url, read_only))
        yield FakeConnection()

    def fake_apply_migrations(connection: object) -> tuple[str, ...]:
        migration_calls.append(connection)
        return ()

    monkeypatch.setattr(api_module, "connect_database", fake_connect_database)
    monkeypatch.setattr(api_module, "apply_migrations", fake_apply_migrations)
    monkeypatch.setenv("DATABASE_URL", "postgresql://runtime-user/db")
    monkeypatch.setenv("MIGRATOR_DATABASE_URL", "postgresql://migrator-user/db")

    with TestClient(create_app()) as client:
        assert connection_calls == [("postgresql://migrator-user/db", False)]
        response = client.get("/health/freshness")

    assert response.status_code == 200
    assert connection_calls == [
        ("postgresql://migrator-user/db", False),
        (None, True),
    ]
    assert len(migration_calls) == 1


# --- Response-contract helpers -------------------------------------------------


@pytest.fixture
def client(monkeypatch: pytest.MonkeyPatch) -> Iterator[TestClient]:
    @contextmanager
    def fake_connect_database(*_args: Any, **_kwargs: Any):
        yield SimpleNamespace()

    monkeypatch.setattr(api_module, "connect_database", fake_connect_database)
    monkeypatch.setattr(api_module, "apply_migrations", lambda _connection: ())
    monkeypatch.setenv("MIGRATOR_DATABASE_URL", "postgresql://migrator-user/db")
    with TestClient(create_app()) as test_client:
        yield test_client


def _offer_history_record() -> OfferHistoryRecord:
    return OfferHistoryRecord(
        offer_version_id=7,
        sync_run_id="00000000-0000-0000-0000-000000000001",
        store="store-a",
        sku="sku-1",
        product_id="product-1",
        title="Whole Milk 1L",
        price=Decimal("1.50"),
        base_qty=Decimal("1000"),
        base_unit="ml",
        pack_count=1,
        in_stock=True,
        source_updated_at=CHANGED_AT,
        valid_from=CHANGED_AT,
        valid_to=None,
        is_current=True,
    )


def _product_offer() -> ProductOffer:
    return ProductOffer(
        rank=1,
        store="store-b",
        sku="sku-9",
        product_id="product-1",
        title="Whole Milk 1L",
        price=Decimal("3.00"),
        quantity=Decimal("2000"),
        unit="ml",
        price_per_100_base=Decimal("0.15"),
        in_stock=True,
        source_updated_at=CHANGED_AT,
    )


def _shrinkflation_event() -> ShrinkflationEvent:
    return ShrinkflationEvent(
        store="store-a",
        sku="sku-1",
        product_id="product-1",
        previous_quantity=Decimal("1000"),
        current_quantity=Decimal("900"),
        unit="ml",
        previous_price=Decimal("2.00"),
        current_price=Decimal("2.00"),
        effective_unit_price_increase_pct=Decimal("11.11"),
        changed_at=CHANGED_AT,
    )


def _price_change_event() -> PriceChangeEvent:
    return PriceChangeEvent(
        store="store-a",
        sku="sku-1",
        product_id="product-1",
        title="Whole Milk 1L",
        previous_price=Decimal("2.00"),
        current_price=Decimal("2.50"),
        price_change=Decimal("0.50"),
        price_change_pct=Decimal("25"),
        direction="increase",
        previous_quantity=Decimal("1000"),
        current_quantity=Decimal("1000"),
        unit="ml",
        changed_at=CHANGED_AT,
    )


def _substitute_candidate() -> SubstituteCandidate:
    return SubstituteCandidate(
        rank=1,
        store="store-a",
        sku="sku-2",
        product_id="product-2",
        product_name="Oat Milk 1L",
        category="Milk",
        price=Decimal("2.10"),
        quantity=Decimal("1000"),
        unit="ml",
        price_per_100_base=Decimal("0.21"),
        allergens=frozenset({"gluten"}),
        dietary_tags=frozenset({"vegan"}),
    )


def _schema_gap_page() -> SchemaGapPage:
    return SchemaGapPage(
        items=(
            SchemaGapItem(
                store="store-a",
                field_path="attributes.brand",
                inferred_type="string",
                sample_value="Acme",
                seen_count=3,
                first_seen_at=CHANGED_AT,
                last_seen_at=CHANGED_AT,
            ),
        ),
        total=1,
        limit=100,
        offset=0,
    )


def _freshness_report() -> FreshnessReport:
    return FreshnessReport(
        checked_at=CHANGED_AT,
        sla_seconds=86400,
        healthy=False,
        stores=(
            StoreFreshness(
                store="store-a",
                last_clean_sync=CHANGED_AT,
                age_seconds=120,
                stale=False,
                latest_run_id="11111111-1111-1111-1111-111111111111",
                latest_run_status="COMPLETED",
                latest_run_started_at=CHANGED_AT,
                accepted_count=42,
                rejected_count=3,
                last_quarantine_reason=None,
                last_quarantine_reasons=(),
                schema_gap_count=2,
            ),
            StoreFreshness(
                store="store-b",
                last_clean_sync=None,
                age_seconds=None,
                stale=True,
                latest_run_status="QUARANTINED",
                accepted_count=10,
                rejected_count=1,
                last_quarantine_reason="vanished_skus",
                last_quarantine_reasons=("vanished_skus",),
                schema_gap_count=0,
            ),
        ),
    )


# --- Success response contracts ------------------------------------------------


def test_product_history_returns_serialized_records(client, monkeypatch) -> None:
    monkeypatch.setattr(
        api_module,
        "get_product_history",
        lambda _conn, _id, *, limit, offset: (_offer_history_record(),),
    )

    response = client.get("/products/product-1/history", params={"limit": 10, "offset": 0})

    assert response.status_code == 200
    records = response.json()
    assert len(records) == 1
    assert records[0]["product_id"] == "product-1"
    assert records[0]["sku"] == "sku-1"
    assert Decimal(str(records[0]["price"])) == Decimal("1.50")
    assert records[0]["is_current"] is True


def test_product_history_missing_product_returns_404(client, monkeypatch) -> None:
    monkeypatch.setattr(api_module, "get_product_history", lambda *_args, **_kwargs: None)

    response = client.get("/products/missing/history")

    assert response.status_code == 404
    assert response.json() == {"detail": "product not found"}


def test_product_offers_returns_ranked_offers(client, monkeypatch) -> None:
    monkeypatch.setattr(
        api_module,
        "get_product_offers",
        lambda _conn, _id, *, limit, offset: (_product_offer(),),
    )

    response = client.get("/products/product-1/offers", params={"limit": 10, "offset": 0})

    assert response.status_code == 200
    offer = response.json()[0]
    assert offer["rank"] == 1
    assert offer["store"] == "store-b"
    assert offer["sku"] == "sku-9"
    assert offer["product_id"] == "product-1"
    assert Decimal(str(offer["price"])) == Decimal("3.00")
    assert Decimal(str(offer["quantity"])) == Decimal("2000")
    assert offer["unit"] == "ml"
    assert Decimal(str(offer["price_per_100_base"])) == Decimal("0.15")
    assert offer["in_stock"] is True


def test_product_offers_missing_product_returns_404(client, monkeypatch) -> None:
    monkeypatch.setattr(api_module, "get_product_offers", lambda *_args, **_kwargs: None)

    response = client.get("/products/missing/offers")

    assert response.status_code == 404
    assert response.json() == {"detail": "product not found"}


def test_product_offers_exposes_bounded_pagination() -> None:
    operation = app.openapi()["paths"]["/products/{id}/offers"]["get"]
    parameters = {parameter["name"]: parameter for parameter in operation["parameters"]}

    assert parameters["limit"]["schema"]["default"] == 100
    assert parameters["limit"]["schema"]["maximum"] == 500
    assert parameters["offset"]["schema"]["default"] == 0
    assert parameters["offset"]["schema"]["minimum"] == 0


def test_shrinkflation_returns_event_contract(client, monkeypatch) -> None:
    monkeypatch.setattr(
        api_module,
        "find_shrinkflation",
        lambda *_args, **_kwargs: (_shrinkflation_event(),),
    )

    response = client.get("/alerts/shrinkflation", params={"store": "store-a"})

    assert response.status_code == 200
    event = response.json()[0]
    assert event["sku"] == "sku-1"
    assert Decimal(str(event["previous_quantity"])) == Decimal("1000")
    assert Decimal(str(event["effective_unit_price_increase_pct"])) == Decimal("11.11")
    assert event["changed_at"].startswith("2026-01-02T08:30:00")


def test_price_changes_returns_event_contract(client, monkeypatch) -> None:
    captured: dict[str, Any] = {}

    def fake_find_price_changes(_conn, **kwargs):
        captured.update(kwargs)
        return (_price_change_event(),)

    monkeypatch.setattr(api_module, "find_price_changes", fake_find_price_changes)

    response = client.get(
        "/alerts/price-changes",
        params={"store": "store-a", "direction": "increase", "days": 7},
    )

    assert response.status_code == 200
    event = response.json()[0]
    assert event["sku"] == "sku-1"
    assert event["direction"] == "increase"
    assert Decimal(str(event["previous_price"])) == Decimal("2.00")
    assert Decimal(str(event["current_price"])) == Decimal("2.50")
    assert Decimal(str(event["price_change"])) == Decimal("0.50")
    assert Decimal(str(event["price_change_pct"])) == Decimal("25")
    assert event["changed_at"].startswith("2026-01-02T08:30:00")
    assert captured["direction"] == "increase"
    assert captured["days"] == 7


def test_price_changes_invalid_direction_maps_to_400(client, monkeypatch) -> None:
    def raise_invalid(*_args, **_kwargs):
        raise ValueError("direction must be 'increase' or 'decrease' when provided")

    monkeypatch.setattr(api_module, "find_price_changes", raise_invalid)

    response = client.get("/alerts/price-changes", params={"direction": "sideways"})

    assert response.status_code == 400
    assert "direction" in response.json()["detail"]


def test_substitutes_returns_ranked_candidates(client, monkeypatch) -> None:
    monkeypatch.setattr(
        api_module,
        "rank_substitutes",
        lambda *_args, **_kwargs: (_substitute_candidate(),),
    )

    response = client.get("/substitutes/sku-1", params={"store": "store-a"})

    assert response.status_code == 200
    candidate = response.json()[0]
    assert candidate["rank"] == 1
    assert candidate["product_name"] == "Oat Milk 1L"
    assert set(candidate["allergens"]) == {"gluten"}
    assert set(candidate["dietary_tags"]) == {"vegan"}


def test_schema_gaps_returns_page_contract(client, monkeypatch) -> None:
    monkeypatch.setattr(api_module, "get_schema_gaps", lambda *_args, **_kwargs: _schema_gap_page())

    response = client.get("/schema-gaps")

    assert response.status_code == 200
    page = response.json()
    assert page["total"] == 1
    assert page["limit"] == 100
    assert page["items"][0]["field_path"] == "attributes.brand"
    assert page["items"][0]["sample_value"] == "Acme"


def test_schema_gap_report_returns_grouped_contract(client, monkeypatch) -> None:
    captured: dict[str, Any] = {}

    def fake_report(_conn, **kwargs):
        captured.update(kwargs)
        return PartnerSchemaChangeReport(
            generated_at=CHANGED_AT,
            since=CHANGED_AT,
            total_fields=1,
            total_stores=1,
            total_seen_count=3,
            partners=(
                PartnerSchemaChanges(
                    store="store-a",
                    field_count=1,
                    total_seen_count=3,
                    fields=(
                        SchemaChangeField(
                            store="store-a",
                            field_path="attributes.loyalty_price",
                            inferred_type="number",
                            sample_value=1.25,
                            seen_count=3,
                            first_seen_at=CHANGED_AT,
                            last_seen_at=CHANGED_AT,
                        ),
                    ),
                ),
            ),
        )

    monkeypatch.setattr(api_module, "get_schema_change_report", fake_report)

    response = client.get(
        "/schema-gaps/report",
        params={"store": "store-a", "since": "2026-01-01T00:00:00+00:00", "limit": 10},
    )

    assert response.status_code == 200
    report = response.json()
    assert report["total_fields"] == 1
    assert report["total_stores"] == 1
    assert report["total_seen_count"] == 3
    field = report["partners"][0]["fields"][0]
    assert report["partners"][0]["store"] == "store-a"
    assert field["field_path"] == "attributes.loyalty_price"
    assert field["inferred_type"] == "number"
    assert Decimal(str(field["sample_value"])) == Decimal("1.25")
    assert captured["store"] == "store-a"
    assert captured["limit"] == 10
    assert captured["since"] == datetime(2026, 1, 1, tzinfo=UTC)


def test_freshness_returns_report_contract(client, monkeypatch) -> None:
    monkeypatch.setattr(
        api_module,
        "get_freshness_report",
        lambda *_args, **_kwargs: _freshness_report(),
    )

    response = client.get("/health/freshness", params={"sla_seconds": 3600})

    assert response.status_code == 200
    report = response.json()
    assert report["healthy"] is False
    assert report["sla_seconds"] == 86400
    assert [store["stale"] for store in report["stores"]] == [False, True]
    store_a, store_b = report["stores"]
    assert store_a["latest_run_status"] == "COMPLETED"
    assert store_a["accepted_count"] == 42
    assert store_a["rejected_count"] == 3
    assert store_a["last_quarantine_reason"] is None
    assert store_a["schema_gap_count"] == 2
    assert store_b["latest_run_status"] == "QUARANTINED"
    assert store_b["last_quarantine_reason"] == "vanished_skus"
    assert store_b["last_quarantine_reasons"] == ["vanished_skus"]


# --- Error-status contracts ----------------------------------------------------


def test_missing_substitute_source_maps_to_404_by_type(client, monkeypatch) -> None:
    """The message deliberately lacks the old ``does not exist`` trigger."""

    def raise_missing(*_args, **_kwargs):
        raise SourceOfferNotFoundError("target offer is absent")

    monkeypatch.setattr(api_module, "rank_substitutes", raise_missing)

    response = client.get("/substitutes/missing", params={"store": "store-a"})

    assert response.status_code == 404
    assert "absent" in response.json()["detail"]


def test_in_stock_substitute_source_maps_to_409_by_type(client, monkeypatch) -> None:
    """The message deliberately lacks the old ``not OUT_OF_STOCK`` trigger."""

    def raise_in_stock(*_args, **_kwargs):
        raise SourceOfferNotOutOfStockError("source offer must be unavailable")

    monkeypatch.setattr(api_module, "rank_substitutes", raise_in_stock)

    response = client.get("/substitutes/in-stock", params={"store": "store-a"})

    assert response.status_code == 409
    assert "unavailable" in response.json()["detail"]


def test_generic_value_error_maps_to_400_even_when_message_looks_like_absence(
    client, monkeypatch
) -> None:
    def raise_generic(*_args, **_kwargs):
        raise ValueError("store does not exist")

    monkeypatch.setattr(api_module, "find_shrinkflation", raise_generic)

    response = client.get("/alerts/shrinkflation")

    assert response.status_code == 400


@pytest.mark.parametrize(
    ("path", "params"),
    [
        ("/products/product-1/history", {"limit": 0}),
        ("/products/product-1/history", {"limit": 501}),
        ("/products/product-1/history", {"offset": -1}),
        ("/products/product-1/offers", {"limit": 501}),
        ("/alerts/price-changes", {"days": 0}),
        ("/substitutes/sku-1", {"store": "store-a", "limit": 501}),
        ("/health/freshness", {"sla_seconds": 0}),
    ],
)
def test_invalid_pagination_and_sla_are_rejected_with_422(client, path, params) -> None:
    response = client.get(path, params=params)

    assert response.status_code == 422


def test_database_error_during_query_maps_to_503(client, monkeypatch) -> None:
    def raise_database_error(*_args, **_kwargs):
        raise psycopg.OperationalError("connection refused")

    monkeypatch.setattr(api_module, "get_freshness_report", raise_database_error)

    response = client.get("/health/freshness")

    assert response.status_code == 503
    assert response.json() == {"detail": "database unavailable"}


def test_database_connection_failure_maps_to_503(monkeypatch) -> None:
    @contextmanager
    def flaky_connect_database(*_args: Any, read_only: bool = False, **_kwargs: Any):
        if read_only:
            raise psycopg.OperationalError("cannot connect")
        yield SimpleNamespace()

    monkeypatch.setattr(api_module, "connect_database", flaky_connect_database)
    monkeypatch.setattr(api_module, "apply_migrations", lambda _connection: ())
    monkeypatch.setenv("MIGRATOR_DATABASE_URL", "postgresql://migrator-user/db")

    with TestClient(create_app()) as test_client:
        response = test_client.get("/health/freshness")

    assert response.status_code == 503
    assert response.json() == {"detail": "database unavailable"}
