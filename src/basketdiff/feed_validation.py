"""Read-only partner CSV feed preflight validation.

This module streams a retailer CSV exactly as a sync would interpret it, but
never writes anywhere: no database connection is opened and nothing is
persisted. It reuses the same row contracts (``RequiredCSVFields``,
``RawPartnerItem``, and the quantity parser) as the sync path so a row that
fails preflight here would also fail (or dead-letter) during sync, and a row
flagged here for a bad quantity or a duplicate SKU would otherwise abort the
whole sync run. Rows are counted one at a time; only a bounded number of
sample errors are retained.
"""

from __future__ import annotations

import csv
from pathlib import Path

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from basketdiff.adapters.validation import (
    RequiredCSVFields,
    contains_surrogate_escape,
    normalize_store_name,
    safe_field_name,
)
from basketdiff.schemas.models import RawPartnerItem
from basketdiff.units import QuantityParseError, normalize_quantity

#: Canonical columns a retailer feed must supply, mirroring the CSV adapter.
REQUIRED_COLUMNS: tuple[str, ...] = ("sku", "title", "price")
_DEFAULT_COLUMNS = {
    "sku": "sku",
    "title": "title",
    "price": "price",
    "quantity_text": "quantity_text",
    "gtin": "gtin",
    "source_updated_at": "source_updated_at",
}
_OPTIONAL_EMPTY_AS_NONE = {"price", "quantity_text", "gtin", "source_updated_at"}
DEFAULT_MAX_SAMPLES = 10
MAX_SAMPLES = 100


class SampleError(BaseModel):
    """One rejected row, retained only up to the configured sample cap."""

    model_config = ConfigDict(extra="forbid")

    line: int
    sku: str | None = None
    fields: list[str] = Field(default_factory=list)
    error: str


class FeedValidationReport(BaseModel):
    """Aggregate result of validating one partner feed without ingesting it."""

    model_config = ConfigDict(extra="forbid")

    store: str
    total_rows: int = 0
    valid_rows: int = 0
    rejected_rows: int = 0
    missing_fields: dict[str, int] = Field(default_factory=dict)
    missing_headers: list[str] = Field(default_factory=list)
    sample_errors: list[SampleError] = Field(default_factory=list)
    fatal_error: str | None = None
    #: True only when the feed parsed cleanly and every row was accepted;
    #: maintained by ``validate_csv_feed`` as the report is finalized.
    valid: bool = True


def _cell(value: str | None, field: str) -> str | None:
    if value == "" and field in _OPTIONAL_EMPTY_AS_NONE:
        return None
    return value


def validate_csv_feed(
    store: str,
    csv_path: str | Path,
    *,
    max_samples: int = DEFAULT_MAX_SAMPLES,
) -> FeedValidationReport:
    """Validate a retailer CSV feed for ``store`` without changing any catalog.

    Returns per-row valid/rejected counts, counts of rows missing each
    required field, any required columns absent from the header, and a
    bounded sample of rejected rows with their first errors. Structural
    problems (empty file, unparseable or duplicated header) are reported via
    ``fatal_error`` instead of raising, so operators always get a report;
    unreadable files and invalid arguments still raise ``OSError`` /
    ``ValueError``.
    """
    normalized_store = normalize_store_name(store)
    if not 0 <= max_samples <= MAX_SAMPLES:
        raise ValueError(f"max_samples must be between 0 and {MAX_SAMPLES}")

    report = FeedValidationReport(store=normalized_store)
    missing_header_fields: set[str] = set()
    seen_skus: set[str] = set()

    def add_sample(line: int, sku: str | None, fields: list[str], error: str) -> None:
        if len(report.sample_errors) < max_samples:
            report.sample_errors.append(SampleError(line=line, sku=sku, fields=fields, error=error))

    with Path(csv_path).open(
        "r", encoding="utf-8-sig", errors="surrogateescape", newline=""
    ) as source:
        reader = csv.reader(source, strict=True)
        try:
            raw_headers = next(reader)
        except StopIteration:
            report.fatal_error = "CSV feed is empty"
            return _finish(report)
        except csv.Error as error:
            report.fatal_error = "CSV header could not be parsed"
            add_sample(1, None, [], str(error))
            return _finish(report)

        if any(contains_surrogate_escape(header) for header in raw_headers):
            report.fatal_error = "CSV header contains invalid UTF-8"
            add_sample(1, None, [], "invalid UTF-8 in CSV header")
            return _finish(report)

        headers = [header.strip() for header in raw_headers]
        report.missing_headers = [
            _DEFAULT_COLUMNS[field]
            for field in sorted(REQUIRED_COLUMNS)
            if _DEFAULT_COLUMNS[field] not in headers
        ]
        if any(not header for header in headers) or len(set(headers)) != len(headers):
            report.fatal_error = "CSV headers must be non-empty and unique"
            add_sample(1, None, [], "CSV headers must be non-empty and unique")
            return _finish(report)

        missing_header_fields = {
            field for field in REQUIRED_COLUMNS if _DEFAULT_COLUMNS[field] not in headers
        }

        while True:
            line_start = reader.line_num + 1
            try:
                cells = next(reader)
            except StopIteration:
                break
            except csv.Error as error:
                report.total_rows += 1
                report.rejected_rows += 1
                add_sample(line_start, None, [], f"csv_parse_error: {error}")
                continue

            if not cells or all(not cell for cell in cells):
                continue
            report.total_rows += 1

            errors: list[tuple[str | None, str]] = []
            row = dict(zip(headers, cells, strict=False))
            sku = safe_field_name(row.get(_DEFAULT_COLUMNS["sku"]))

            if any(contains_surrogate_escape(cell) for cell in cells):
                errors.append((None, "invalid UTF-8 in CSV record"))
            if len(cells) > len(headers):
                errors.append((None, "record has extra columns"))
            for field in REQUIRED_COLUMNS:
                if field in missing_header_fields:
                    continue
                value = row.get(_DEFAULT_COLUMNS[field])
                if value is None or not value.strip():
                    report.missing_fields[field] = report.missing_fields.get(field, 0) + 1
                    errors.append((field, "missing required field"))

            if not errors:
                errors.extend(_validate_row(normalized_store, row, seen_skus, sku))

            if errors:
                report.rejected_rows += 1
                fields = [field for field, _ in errors if field is not None]
                message = "; ".join(f"{field}: {text}" if field else text for field, text in errors)
                add_sample(line_start, sku, fields, message)
            else:
                report.valid_rows += 1
                assert sku is not None
                seen_skus.add(sku)

    return _finish(report, missing_header_fields=missing_header_fields)


def _finish(
    report: FeedValidationReport, *, missing_header_fields: set[str] | None = None
) -> FeedValidationReport:
    """Fill in counts for required columns absent from the header entirely."""
    for field in missing_header_fields or set():
        # Every data row is missing a column that is not there at all; an
        # empty feed still records the absent field once.
        count = report.total_rows if report.total_rows > 0 else 1
        report.missing_fields[field] = count
    report.valid = (
        report.fatal_error is None
        and not report.missing_headers
        and report.rejected_rows == 0
        and not report.missing_fields
    )
    return report


def _validate_row(
    store: str,
    row: dict[str, str],
    seen_skus: set[str],
    sku: str | None,
) -> list[tuple[str | None, str]]:
    """Validate one structurally complete row against the sync contracts."""
    errors: list[tuple[str | None, str]] = []
    normalized = {
        field: _cell(row.get(source_column), field)
        for field, source_column in _DEFAULT_COLUMNS.items()
    }
    try:
        required = RequiredCSVFields.model_validate(normalized)
    except ValidationError as error:
        for err in error.errors():
            field = str(err["loc"][0]) if err["loc"] else None
            errors.append((field, str(err["msg"])))
        return errors

    mapped_columns = set(_DEFAULT_COLUMNS.values())
    attributes = {key: value for key, value in row.items() if key not in mapped_columns}
    try:
        item = RawPartnerItem.model_validate(
            {**required.model_dump(), "store": store, "attributes": attributes}
        )
    except ValidationError as error:
        for entry in error.errors():
            field = str(entry["loc"][0]) if entry["loc"] else None
            errors.append((field, str(entry["msg"])))
        return errors

    if item.quantity_text:
        try:
            normalize_quantity(item.quantity_text)
        except QuantityParseError as error:
            errors.append(("quantity_text", str(error)))

    if sku is not None and sku in seen_skus:
        errors.append(("sku", f"duplicate sku in feed: {sku!r}"))

    return errors
