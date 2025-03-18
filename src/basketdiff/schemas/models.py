"""Canonical and partner-facing data contracts shared across pipeline boundaries."""

from __future__ import annotations

import json
import math
from datetime import UTC, datetime
from decimal import Decimal
from typing import Annotated, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, field_validator

Unit = Literal["g", "ml", "count"]
NonEmptyString = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]
NonNegativeDecimal = Annotated[Decimal, Field(ge=Decimal("0"))]
PositiveDecimal = Annotated[Decimal, Field(gt=Decimal("0"))]


def validate_gtin(value: str | None) -> str | None:
    """Normalize and verify a GTIN-8, GTIN-12, GTIN-13, or GTIN-14 value."""
    if value is None:
        return None
    digits = value.strip()
    if len(digits) not in {8, 12, 13, 14} or not digits.isascii() or not digits.isdigit():
        raise ValueError("GTIN must contain 8, 12, 13, or 14 digits")
    weighted_sum = sum(
        int(digit) * (3 if position % 2 == 0 else 1)
        for position, digit in enumerate(reversed(digits[:-1]))
    )
    expected_check_digit = (10 - weighted_sum % 10) % 10
    if int(digits[-1]) != expected_check_digit:
        raise ValueError("GTIN check digit is invalid")
    return digits


def normalize_source_timestamp(value: datetime | None) -> datetime | None:
    """Interpret naive source times as UTC and normalize aware values to UTC."""
    if value is None:
        return None
    if value.tzinfo is None or value.utcoffset() is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def _validate_json_value(value: object, depth: int = 0) -> None:
    if depth > 64:
        raise ValueError("sample_value nesting must not exceed 64 levels")
    if isinstance(value, str):
        try:
            value.encode("utf-8")
        except UnicodeEncodeError as error:
            raise ValueError("strings must contain valid Unicode") from error
        return
    if value is None or isinstance(value, (bool, int)):
        return
    if isinstance(value, float):
        if math.isfinite(value):
            return
        raise ValueError("sample_value must contain only finite JSON numbers")
    if isinstance(value, list):
        for child in value:
            _validate_json_value(child, depth + 1)
        return
    if isinstance(value, dict):
        if any(not isinstance(key, str) for key in value):
            raise ValueError("sample_value object keys must be strings")
        for child in value.values():
            _validate_json_value(child, depth + 1)
        return
    raise ValueError("sample_value must be JSON-compatible")


class BasketDiffModel(BaseModel):
    """Shared strictness policy: reject unknown fields rather than losing partner data."""

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)


class RawPartnerItem(BasketDiffModel):
    """A minimally interpreted item at the boundary of a partner feed."""

    store: NonEmptyString
    sku: NonEmptyString
    title: NonEmptyString
    price: NonNegativeDecimal | None = None
    quantity_text: str | None = None
    gtin: str | None = None
    source_updated_at: datetime | None = None
    attributes: dict[str, object] = Field(default_factory=dict)

    @field_validator("store", "sku", "title", "quantity_text", "gtin")
    @classmethod
    def validate_unicode_text(cls, value: str | None) -> str | None:
        if value is not None:
            _validate_json_value(value)
        return value

    @field_validator("attributes")
    @classmethod
    def validate_attributes(cls, value: dict[str, object]) -> dict[str, object]:
        _validate_json_value(value)
        return value

    @field_validator("gtin")
    @classmethod
    def validate_gtin_field(cls, value: str | None) -> str | None:
        return validate_gtin(value)

    @field_validator("source_updated_at")
    @classmethod
    def normalize_source_updated_at(cls, value: datetime | None) -> datetime | None:
        return normalize_source_timestamp(value)


class CanonicalProduct(BasketDiffModel):
    """A store-independent product identity, independent of a sellable offer."""

    product_id: NonEmptyString
    name: NonEmptyString
    brand: str | None = None
    category: str | None = None
    allergens: frozenset[str] = Field(default_factory=frozenset)
    dietary_tags: frozenset[str] = Field(default_factory=frozenset)
    allergens_complete: bool = False
    dietary_tags_complete: bool = False
    gtin: str | None = None
    quantity: NormalizedQuantity | None = None

    @field_validator("gtin")
    @classmethod
    def validate_gtin_field(cls, value: str | None) -> str | None:
        return validate_gtin(value)


class NormalizedQuantity(BasketDiffModel):
    """A total quantity in a stable base unit, retaining the number of retail packs."""

    amount: PositiveDecimal
    unit: Unit
    pack_count: int = Field(default=1, ge=1)


class StoreOffer(BasketDiffModel):
    """A store-specific, time-varying offer for a product or unresolved SKU."""

    store: NonEmptyString
    sku: NonEmptyString
    product_id: str | None = None
    title: NonEmptyString
    price: NonNegativeDecimal
    quantity: NormalizedQuantity | None = None
    in_stock: bool = True
    source_updated_at: datetime | None = None

    @field_validator("source_updated_at")
    @classmethod
    def normalize_source_updated_at(cls, value: datetime | None) -> datetime | None:
        return normalize_source_timestamp(value)


class SchemaGapObservation(BasketDiffModel):
    """One typed observation of an unmapped field in a partner payload."""

    store: NonEmptyString
    field_path: NonEmptyString
    inferred_type: Literal["null", "boolean", "integer", "number", "string", "array", "object"]
    sample_value: object
    seen_count: int = Field(default=1, ge=1)

    @field_validator("sample_value")
    @classmethod
    def validate_json_sample(cls, value: object) -> object:
        _validate_json_value(value)
        try:
            serialized = json.dumps(value, allow_nan=False, separators=(",", ":"))
        except (TypeError, ValueError) as error:
            raise ValueError("sample_value must be JSON-compatible") from error
        if len(serialized.encode("utf-8")) > 4096:
            raise ValueError("sample_value must not exceed 4096 UTF-8 bytes")
        return value


class DeadLetterRecord(BasketDiffModel):
    """One source record rejected at a feed boundary."""

    sync_run_id: UUID
    store: NonEmptyString
    sku: NonEmptyString | None = None
    raw_payload: dict[str, object]
    error_code: Annotated[
        str, StringConstraints(strip_whitespace=True, min_length=1, max_length=128)
    ]
    error_message: Annotated[
        str, StringConstraints(strip_whitespace=True, min_length=1, max_length=2000)
    ]

    @field_validator("raw_payload")
    @classmethod
    def validate_raw_payload(cls, value: dict[str, object]) -> dict[str, object]:
        _validate_json_value(value)
        return value


def price_per_100_base(price: Decimal, quantity: NormalizedQuantity) -> Decimal:
    """Return the price for 100 base units using decimal arithmetic."""
    if price < 0:
        raise ValueError("price must be non-negative")
    return price * Decimal("100") / quantity.amount
