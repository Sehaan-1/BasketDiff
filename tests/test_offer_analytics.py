from datetime import UTC, datetime
from decimal import Decimal
from types import SimpleNamespace
from typing import Any

import pytest
from psycopg.pq import TransactionStatus

from basketdiff.db.analytics import (
    effective_unit_price_increase_percent,
    find_price_changes,
    get_product_offers,
    price_change_percent,
)

CHANGED_AT = datetime(2026, 1, 2, 8, 30, tzinfo=UTC)


class _FakeConnection:
    info = SimpleNamespace(transaction_status=TransactionStatus.IDLE)

    def __init__(self, exists: bool, rows: list[tuple[Any, ...]]) -> None:
        self._exists = exists
        self._rows = rows
        self.queries: list[str] = []

    def execute(self, query: str, _params: tuple[Any, ...] = ()) -> SimpleNamespace:
        self.queries.append(query)
        if "canonical_products" in query:
            return SimpleNamespace(fetchone=lambda: (1,) if self._exists else None)
        return SimpleNamespace(fetchall=lambda: list(self._rows))


def _offer_rows() -> list[tuple[Any, ...]]:
    return [
        ("store-a", "sku-1", "Milk 1L", Decimal("1.50"), Decimal("1000"), "ml", True, CHANGED_AT),
        ("store-b", "sku-9", "Milk 2L", Decimal("2.80"), Decimal("2000"), "ml", True, CHANGED_AT),
        (
            "store-c",
            "sku-5",
            "Milk 500ml",
            Decimal("0.80"),
            Decimal("500"),
            "ml",
            False,
            CHANGED_AT,
        ),
    ]


def test_get_product_offers_ranks_by_price_per_100_across_stores() -> None:
    offers = get_product_offers(_FakeConnection(True, _offer_rows()), "product-1")

    assert offers is not None
    # 2.80/2000ml = 0.14, 1.50/1000ml = 0.15, 0.80/500ml = 0.16 per 100ml.
    assert [offer.sku for offer in offers] == ["sku-9", "sku-1", "sku-5"]
    assert [offer.rank for offer in offers] == [1, 2, 3]
    assert [offer.price_per_100_base for offer in offers] == [
        Decimal("0.14"),
        Decimal("0.15"),
        Decimal("0.16"),
    ]
    assert offers[0].store == "store-b"
    assert offers[0].quantity == Decimal("2000")
    assert offers[0].unit == "ml"
    assert offers[-1].in_stock is False


def test_get_product_offers_paginates_after_ranking() -> None:
    offers = get_product_offers(
        _FakeConnection(True, _offer_rows()), "product-1", limit=1, offset=1
    )

    assert offers is not None
    assert [offer.sku for offer in offers] == ["sku-1"]
    assert offers[0].rank == 2


def test_get_product_offers_missing_product_returns_none() -> None:
    assert get_product_offers(_FakeConnection(False, []), "missing") is None


def test_get_product_offers_rejects_unbounded_page() -> None:
    with pytest.raises(ValueError, match="limit must be between 1 and 500"):
        get_product_offers(_FakeConnection(True, []), "product-1", limit=501)


def _price_change_rows() -> list[tuple[Any, ...]]:
    return [
        (
            "store-a",
            "sku-1",
            "product-1",
            "Milk 1L",
            Decimal("2.00"),
            Decimal("2.50"),
            Decimal("1000"),
            Decimal("1000"),
            "ml",
            CHANGED_AT,
        ),
        (
            "store-a",
            "sku-2",
            "product-2",
            "Eggs 12",
            Decimal("4.00"),
            Decimal("3.00"),
            Decimal("12"),
            Decimal("12"),
            "count",
            CHANGED_AT,
        ),
    ]


def test_price_change_percent_is_signed() -> None:
    assert price_change_percent(Decimal("2.00"), Decimal("2.50")) == Decimal("25")
    assert price_change_percent(Decimal("4.00"), Decimal("3.00")) == Decimal("-25")
    with pytest.raises(ValueError, match="positive"):
        price_change_percent(Decimal("0"), Decimal("1"))


def test_find_price_changes_reports_increases_and_drops() -> None:
    events = find_price_changes(_FakeConnection(True, _price_change_rows()))

    assert [event.sku for event in events] == ["sku-1", "sku-2"]
    increase, decrease = events
    assert increase.direction == "increase"
    assert increase.price_change == Decimal("0.50")
    assert increase.price_change_pct == Decimal("25")
    assert decrease.direction == "decrease"
    assert decrease.price_change == Decimal("-1.00")
    assert decrease.price_change_pct == Decimal("-25")
    assert decrease.unit == "count"


def test_find_price_changes_rejects_invalid_filters() -> None:
    with pytest.raises(ValueError, match="direction"):
        find_price_changes(_FakeConnection(True, []), direction="sideways")
    with pytest.raises(ValueError, match="days"):
        find_price_changes(_FakeConnection(True, []), days=0)
    with pytest.raises(ValueError, match="limit must be between 1 and 500"):
        find_price_changes(_FakeConnection(True, []), limit=501)


def test_shrinkflation_calculation_uses_exact_decimal_ratio() -> None:
    hike = effective_unit_price_increase_percent(
        previous_price=Decimal("100"),
        previous_quantity=Decimal("500"),
        current_price=Decimal("100"),
        current_quantity=Decimal("425"),
    )
    assert isinstance(hike, Decimal)
    assert Decimal("17.64") < hike < Decimal("17.65")
    assert hike.quantize(Decimal("0.1")) == Decimal("17.6")


def test_shrinkflation_math_rejects_non_shrink_or_price_drop() -> None:
    with pytest.raises(ValueError, match="smaller"):
        effective_unit_price_increase_percent(
            Decimal("100"), Decimal("500"), Decimal("100"), Decimal("500")
        )
    with pytest.raises(ValueError, match="flat or higher"):
        effective_unit_price_increase_percent(
            Decimal("100"), Decimal("500"), Decimal("99"), Decimal("425")
        )
    with pytest.raises(ValueError, match="positive"):
        effective_unit_price_increase_percent(
            Decimal("0"), Decimal("500"), Decimal("100"), Decimal("425")
        )
