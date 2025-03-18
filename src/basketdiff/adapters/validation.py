"""Source-row validation models and preservation of undecodable CSV cells."""

import base64
from collections.abc import Sequence
from datetime import datetime

from pydantic import BaseModel, ConfigDict

from basketdiff.schemas.models import NonEmptyString, NonNegativeDecimal


def normalize_store_name(value: object) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError("store must be a non-empty string")
    normalized = value.strip()
    try:
        normalized.encode("utf-8")
    except UnicodeEncodeError as error:
        raise ValueError("store must contain valid Unicode") from error
    return normalized


class RequiredCSVFields(BaseModel):
    """A retailer row contract: unlike raw partner records, price is required here."""

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    sku: NonEmptyString
    title: NonEmptyString
    price: NonNegativeDecimal
    quantity_text: str | None = None
    gtin: str | None = None
    source_updated_at: datetime | None = None


def contains_surrogate_escape(value: str | None) -> bool:
    """Return true when UTF-8 decoding preserved one or more invalid input bytes."""
    return value is not None and any(0xDC80 <= ord(character) <= 0xDCFF for character in value)


def safe_csv_payload(headers: Sequence[str], values: Sequence[str | None]) -> dict[str, object]:
    """Build a JSON-safe row payload, base64-encoding only invalid UTF-8 cells."""
    payload: dict[str, object] = {}
    for index, value in enumerate(values):
        key = headers[index] if index < len(headers) else f"extra_column_{index - len(headers) + 1}"
        if contains_surrogate_escape(value):
            assert value is not None
            raw_bytes = value.encode("utf-8", errors="surrogateescape")
            payload[key] = {"invalid_utf8_base64": base64.b64encode(raw_bytes).decode("ascii")}
        else:
            payload[key] = value
    return payload


def safe_field_name(value: object) -> str | None:
    """Normalize a partner-provided identifier without coercing arbitrary structures."""
    if isinstance(value, str) and value.strip():
        return value.strip()
    if isinstance(value, int) and not isinstance(value, bool):
        return str(value)
    return None


def menu_text(value: object) -> str | None:
    """Normalize a non-empty title-like menu field."""
    return value.strip() if isinstance(value, str) and value.strip() else None
