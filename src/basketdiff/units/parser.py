"""Deterministic parser for common retail pack-size strings."""

import re
from decimal import Decimal, InvalidOperation

from basketdiff.schemas.models import NormalizedQuantity, Unit

_UNIT_ALIASES: dict[str, tuple[Unit, Decimal]] = {
    "kilograms": ("g", Decimal("1000")),
    "kilogram": ("g", Decimal("1000")),
    "kgs": ("g", Decimal("1000")),
    "kg": ("g", Decimal("1000")),
    "grams": ("g", Decimal("1")),
    "gram": ("g", Decimal("1")),
    "g": ("g", Decimal("1")),
    "milligrams": ("g", Decimal("0.001")),
    "milligram": ("g", Decimal("0.001")),
    "mg": ("g", Decimal("0.001")),
    "litres": ("ml", Decimal("1000")),
    "liters": ("ml", Decimal("1000")),
    "litre": ("ml", Decimal("1000")),
    "liter": ("ml", Decimal("1000")),
    "ltrs": ("ml", Decimal("1000")),
    "ltr": ("ml", Decimal("1000")),
    "lt": ("ml", Decimal("1000")),
    "l": ("ml", Decimal("1000")),
    "millilitres": ("ml", Decimal("1")),
    "milliliters": ("ml", Decimal("1")),
    "millilitre": ("ml", Decimal("1")),
    "milliliter": ("ml", Decimal("1")),
    "ml": ("ml", Decimal("1")),
    "pieces": ("count", Decimal("1")),
    "piece": ("count", Decimal("1")),
    "pcs": ("count", Decimal("1")),
    "pc": ("count", Decimal("1")),
    "counts": ("count", Decimal("1")),
    "count": ("count", Decimal("1")),
    "ct": ("count", Decimal("1")),
}
_UNIT_PATTERN = "|".join(re.escape(alias) for alias in sorted(_UNIT_ALIASES, key=len, reverse=True))
_PACKAGING_WORDS = "tetra(?:\\s*pack)?|bottle|pouch|can|jar|box|bag|sachet|pack|packet"
_QUANTITY_PATTERN = re.compile(
    rf"^\s*(?:(?P<packs>\d+)\s*[x×]\s*)?"
    rf"(?P<amount>(?:\d+(?:\.\d*)?|\.\d+))\s*"
    rf"(?P<unit>{_UNIT_PATTERN})"
    rf"(?:\s+(?:{_PACKAGING_WORDS}))?\s*$",
    re.IGNORECASE,
)


class QuantityParseError(ValueError):
    """Raised when a quantity is ambiguous, unsupported, or invalid."""


def normalize_quantity(text: str) -> NormalizedQuantity:
    """Parse a retail quantity into grams, millilitres, or item count.

    Supported input is one quantity or a count-prefixed multipack, optionally followed
    by a known packaging descriptor. Unknown suffixes and units are rejected.
    """
    if not isinstance(text, str) or not text.strip():
        raise QuantityParseError("quantity must be a non-empty string")

    match = _QUANTITY_PATTERN.fullmatch(text)
    if match is None:
        raise QuantityParseError(f"unsupported or malformed quantity: {text!r}")

    try:
        per_pack_amount = Decimal(match.group("amount"))
        pack_count = int(match.group("packs") or "1")
    except (InvalidOperation, ValueError) as error:
        raise QuantityParseError(f"invalid numeric quantity: {text!r}") from error

    if per_pack_amount <= 0:
        raise QuantityParseError("quantity must be greater than zero")
    if pack_count < 1:
        raise QuantityParseError("pack count must be greater than zero")

    base_unit, multiplier = _UNIT_ALIASES[match.group("unit").lower()]
    amount = per_pack_amount * multiplier * pack_count
    if base_unit == "count" and amount != amount.to_integral_value():
        raise QuantityParseError("item count must be a whole number")

    return NormalizedQuantity(amount=amount, unit=base_unit, pack_count=pack_count)
