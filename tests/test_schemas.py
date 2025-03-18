from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal

import pytest
from pydantic import ValidationError

from basketdiff.schemas import CanonicalProduct, RawPartnerItem, StoreOffer
from basketdiff.units import normalize_quantity


def test_partner_item_accepts_optional_price_and_preserves_extra_attributes() -> None:
    item = RawPartnerItem(
        store="  store-a ",
        sku="sku-1",
        title="Milk",
        attributes={"partner_flag": True},
    )
    assert item.store == "store-a"
    assert item.price is None
    assert item.attributes == {"partner_flag": True}


def test_canonical_product_defaults_collections_without_sharing_state() -> None:
    first = CanonicalProduct(product_id="p1", name="Milk")
    second = CanonicalProduct(product_id="p2", name="Bread")
    assert first.allergens == frozenset()
    assert second.dietary_tags == frozenset()


def test_store_offer_validates_price_and_quantity_contract() -> None:
    offer = StoreOffer(
        store="store-a",
        sku="sku-1",
        title="Milk",
        price=Decimal("42.50"),
        quantity=normalize_quantity("1L Tetra"),
    )
    assert offer.quantity is not None
    assert offer.quantity.amount == Decimal("1000")
    with pytest.raises(ValidationError):
        StoreOffer(store="store-a", sku="sku-1", title="Milk", price=Decimal("-1"))


def test_unknown_schema_fields_are_not_silently_discarded() -> None:
    with pytest.raises(ValidationError):
        RawPartnerItem(store="store-a", sku="sku-1", title="Milk", surprise="value")


def test_source_timestamps_are_normalized_to_utc() -> None:
    naive = RawPartnerItem(
        store="store-a", sku="sku-1", title="Milk", source_updated_at="2026-10-01T12:00:00"
    )
    offset = StoreOffer(
        store="store-a",
        sku="sku-1",
        title="Milk",
        price=Decimal("1"),
        source_updated_at=datetime(2026, 10, 1, 15, tzinfo=timezone(timedelta(hours=3))),
    )
    assert naive.source_updated_at == datetime(2026, 10, 1, 12, tzinfo=UTC)
    assert offset.source_updated_at == datetime(2026, 10, 1, 12, tzinfo=UTC)
