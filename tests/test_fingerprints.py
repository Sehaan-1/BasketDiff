from decimal import Decimal

from basketdiff.db.fingerprints import content_hash
from basketdiff.schemas import StoreOffer
from basketdiff.units import normalize_quantity


def make_offer(
    *, price: str = "42.50", quantity: str = "500 g", in_stock: bool = True, title: str = "Milk"
) -> StoreOffer:
    return StoreOffer(
        store="store-a",
        sku="sku-1",
        title=title,
        price=Decimal(price),
        quantity=normalize_quantity(quantity),
        in_stock=in_stock,
    )


def test_hash_is_stable_for_equivalent_decimal_representations() -> None:
    assert content_hash(make_offer(price="42.50")) == content_hash(make_offer(price="42.5"))


def test_hash_changes_for_each_commercial_field() -> None:
    baseline = content_hash(make_offer())
    assert content_hash(make_offer(price="43")) != baseline
    assert content_hash(make_offer(quantity="425 g")) != baseline
    assert content_hash(make_offer(in_stock=False)) != baseline
    assert content_hash(make_offer(title="Milk 500g")) != baseline
    assert content_hash(make_offer(quantity="500 ml")) != baseline


def test_hash_does_not_include_store_key_or_source_timestamp() -> None:
    first = make_offer()
    equivalent = first.model_copy(
        update={
            "store": "store-b",
            "sku": "sku-2",
            "source_updated_at": "2026-12-10T12:00:00Z",
        }
    )
    assert content_hash(first) == content_hash(equivalent)
