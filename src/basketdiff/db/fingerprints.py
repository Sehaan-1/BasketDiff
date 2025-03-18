"""Stable content fingerprints for commercial offer fields."""

import hashlib
import json
from decimal import Decimal

from basketdiff.schemas.models import StoreOffer


def _canonical_decimal(value: Decimal) -> str:
    if value.is_zero():
        return "0"
    formatted = format(value, "f")
    if "." in formatted:
        formatted = formatted.rstrip("0").rstrip(".")
    return formatted


def content_hash(offer: StoreOffer) -> str:
    """Return a SHA-256 digest over canonical price, total quantity, unit, stock, and title."""
    quantity = offer.quantity
    payload = {
        "base_qty": _canonical_decimal(quantity.amount) if quantity is not None else None,
        "base_unit": quantity.unit if quantity is not None else None,
        "in_stock": offer.in_stock,
        "price": _canonical_decimal(offer.price),
        "title": offer.title,
    }
    encoded = json.dumps(payload, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()
