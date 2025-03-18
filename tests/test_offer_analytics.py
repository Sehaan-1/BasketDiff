from decimal import Decimal

import pytest

from basketdiff.db.analytics import effective_unit_price_increase_percent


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
