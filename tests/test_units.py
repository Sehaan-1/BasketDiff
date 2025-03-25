from decimal import Decimal

import pytest

from basketdiff.schemas.models import NormalizedQuantity, price_per_100_base
from basketdiff.units import QuantityParseError, normalize_quantity

hypothesis = pytest.importorskip("hypothesis")
given = hypothesis.given
settings = hypothesis.settings
st = pytest.importorskip("hypothesis.strategies")


@pytest.mark.parametrize(
    ("text", "amount", "unit", "pack_count"),
    [
        ("500g", "500", "g", 1),
        ("0.5 kg", "500.0", "g", 1),
        ("2 x 250 ml", "500", "ml", 2),
        ("1L Tetra", "1000", "ml", 1),
        ("6 pcs", "6", "count", 1),
        ("2×6 pieces", "12", "count", 2),
    ],
)
def test_examples_normalize_to_base_units(
    text: str, amount: str, unit: str, pack_count: int
) -> None:
    result = normalize_quantity(text)
    assert result.amount == Decimal(amount)
    assert result.unit == unit
    assert result.pack_count == pack_count


@settings(max_examples=500, deadline=None)
@given(
    grams=st.integers(min_value=1, max_value=1_000_000),
    price=st.integers(min_value=0, max_value=1_000_000),
)
def test_mass_scale_invariance_and_non_negative_unit_price(grams: int, price: int) -> None:
    grams_quantity = normalize_quantity(f"{grams} g")
    kilograms_quantity = normalize_quantity(f"{Decimal(grams) / Decimal('1000')} kg")
    assert grams_quantity.amount == kilograms_quantity.amount == Decimal(grams)
    assert grams_quantity.unit == kilograms_quantity.unit == "g"
    assert grams_quantity.amount > 0
    assert price_per_100_base(Decimal(price), grams_quantity) >= 0


@settings(max_examples=500, deadline=None)
@given(
    packs=st.integers(min_value=1, max_value=100),
    size=st.integers(min_value=1, max_value=100_000),
    unit=st.sampled_from([("g", Decimal("1")), ("ml", Decimal("1")), ("pcs", Decimal("1"))]),
)
def test_multipack_total_is_pack_count_times_each_pack(
    packs: int, size: int, unit: tuple[str, Decimal]
) -> None:
    alias, scale = unit
    result = normalize_quantity(f"{packs} x {size} {alias}")
    assert result.amount == Decimal(packs * size) * scale
    assert result.pack_count == packs


@pytest.mark.parametrize(
    "text",
    ["", "500", "0 g", "-5g", "2 x 0 ml", "1 cup", "500g mystery", "2.5 pcs", "1,000g"],
)
def test_malformed_or_unsupported_quantities_are_rejected(text: str) -> None:
    with pytest.raises(QuantityParseError):
        normalize_quantity(text)


def test_price_per_100_base_uses_total_pack_quantity() -> None:
    quantity = normalize_quantity("2 x 250 g")
    assert price_per_100_base(Decimal("40"), quantity) == Decimal("8")


def test_normalized_quantity_rejects_non_positive_amount() -> None:
    with pytest.raises(ValueError):
        NormalizedQuantity(amount=Decimal("0"), unit="g")
