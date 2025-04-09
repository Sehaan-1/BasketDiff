"""Constant-memory CSV adapter for supermarket product feeds."""

from __future__ import annotations

import base64
import csv
from collections import deque
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from pathlib import Path
from typing import Any, TextIO
from uuid import UUID

from pydantic import ValidationError

from basketdiff.adapters.base import AdapterFeedError, DeadLetterSink
from basketdiff.adapters.dead_letters import DEFAULT_MAX_PAYLOAD_BYTES, DeadLetterBuffer
from basketdiff.adapters.validation import (
    RequiredCSVFields,
    contains_surrogate_escape,
    normalize_store_name,
    safe_csv_payload,
    safe_field_name,
)
from basketdiff.schemas import RawPartnerItem

_DEFAULT_COLUMNS = {
    "sku": "sku",
    "title": "title",
    "price": "price",
    "quantity_text": "quantity_text",
    "gtin": "gtin",
    "source_updated_at": "source_updated_at",
}
_REQUIRED_COLUMNS = {"sku", "title", "price"}
_MAX_PARSE_ERROR_BYTES = 4 * 1024
#: One logical CSV record may not exceed this many bytes; larger rows are dead-lettered with
#: explicit truncation metadata instead of being retained whole. Also applied to csv's own
#: per-field ceiling so a single unquoted cell cannot be read without bound.
DEFAULT_MAX_ROW_BYTES = 64 * 1024
#: Header cells are small by nature; a larger header cell is a malformed feed.
MAX_HEADER_CELL_BYTES = 8 * 1024

_RECORD_TOO_LARGE = "csv_record_too_large"


class _TrackingTextLines:
    def __init__(self, source: TextIO) -> None:
        self._source = source
        self._line_number = 0
        self.bytes_consumed = 0
        self._recent_lines: deque[tuple[int, str]] = deque(maxlen=64)

    def __iter__(self) -> _TrackingTextLines:
        return self

    def __next__(self) -> str:
        line = next(self._source)
        self._line_number += 1
        self.bytes_consumed += len(line.encode("utf-8", errors="surrogateescape"))
        self._recent_lines.append((self._line_number, line))
        return line

    def raw_payload(self, line_start: int, line_end: int) -> dict[str, object]:
        selected = [line for number, line in self._recent_lines if line_start <= number <= line_end]
        raw_bytes = "".join(selected).encode("utf-8", errors="surrogateescape")
        missing_earlier_lines = bool(
            line_start < self._recent_lines[0][0] if self._recent_lines else line_start <= line_end
        )
        truncated = missing_earlier_lines or len(raw_bytes) > _MAX_PARSE_ERROR_BYTES
        return {
            "raw_lines_base64": base64.b64encode(raw_bytes[:_MAX_PARSE_ERROR_BYTES]).decode(
                "ascii"
            ),
            "truncated": truncated,
        }


class _RowTooLarge(Exception):
    """A logical CSV record exceeded the configured byte ceiling."""

    def __init__(
        self, *, line_start: int, payload: dict[str, object], cause: BaseException | None = None
    ) -> None:
        super().__init__(f"CSV record at line {line_start} exceeds the row byte limit")
        self.line_start = line_start
        self.payload = payload
        if cause is not None:
            self.__cause__ = cause


def _row_bytes(cells: Sequence[str]) -> int:
    """Byte size of a parsed record as it would be preserved in a payload."""
    return sum(len(cell.encode("utf-8", errors="surrogatepass")) for cell in cells)


class SupermarketCSVAdapter:
    """Yield validated CSV records one row at a time and DLQ invalid rows in bounded batches."""

    def __init__(
        self,
        source: str | Path | TextIO,
        *,
        store: str,
        sync_run_id: UUID,
        dead_letter_sink: DeadLetterSink,
        column_map: Mapping[str, str] | None = None,
        delimiter: str = ",",
        dlq_batch_size: int = 100,
        max_row_bytes: int = DEFAULT_MAX_ROW_BYTES,
        max_batch_bytes: int = 256 * 1024,
        max_record_bytes: int = DEFAULT_MAX_PAYLOAD_BYTES,
    ) -> None:
        normalized_store = normalize_store_name(store)
        if not 1 <= dlq_batch_size <= 1000:
            raise ValueError("dlq_batch_size must be between 1 and 1000")
        if not 1024 <= max_row_bytes <= 16 * 1024 * 1024:
            raise ValueError("max_row_bytes must be between 1024 and 16 MiB")
        if len(delimiter) != 1:
            raise ValueError("delimiter must be exactly one character")
        self.source = source
        self.store = normalized_store
        self.sync_run_id = sync_run_id
        self.dead_letter_sink = dead_letter_sink
        self.column_map = {**_DEFAULT_COLUMNS, **(column_map or {})}
        self._validate_column_map()
        self.delimiter = delimiter
        self.dlq_batch_size = dlq_batch_size
        self.max_row_bytes = max_row_bytes
        self.max_batch_bytes = max_batch_bytes
        self.max_record_bytes = max_record_bytes

    def fetch_stream(self) -> Iterator[RawPartnerItem]:
        buffer = DeadLetterBuffer(
            self.dead_letter_sink,
            self.sync_run_id,
            self.store,
            batch_size=self.dlq_batch_size,
            max_bytes=self.max_batch_bytes,
            max_record_bytes=self.max_record_bytes,
            max_buffered_bytes=self.max_batch_bytes,
        )
        try:
            with self._open_source() as source:
                tracked_lines = _TrackingTextLines(source)
                reader = csv.reader(tracked_lines, delimiter=self.delimiter, strict=True)
                try:
                    headers = self._read_header(reader)
                except StopIteration as error:
                    raise AdapterFeedError("CSV feed is empty") from error
                except csv.Error as error:
                    buffer.add_error(
                        sku=None,
                        raw_payload=tracked_lines.raw_payload(1, tracked_lines._line_number),
                        error_code="csv_header_parse_error",
                        error_message=str(error),
                    )
                    raise AdapterFeedError("CSV header could not be parsed") from error
                if any(contains_surrogate_escape(header) for header in headers):
                    raw_header = ",".join(headers).encode("utf-8", errors="surrogateescape")
                    buffer.add_error(
                        sku=None,
                        raw_payload={
                            "header_bytes_base64": base64.b64encode(raw_header).decode("ascii")
                        },
                        error_code="csv_invalid_utf8_header",
                        error_message="invalid UTF-8 in CSV header",
                    )
                    raise AdapterFeedError("CSV header contains invalid UTF-8")
                headers = [header.strip() for header in headers]
                if any(not header for header in headers) or len(set(headers)) != len(headers):
                    buffer.add_error(
                        sku=None,
                        raw_payload={"headers": headers},
                        error_code="csv_invalid_header",
                        error_message="CSV headers must be non-empty and unique",
                    )
                    raise AdapterFeedError("CSV headers must be non-empty and unique")
                self._check_required_headers(headers, buffer)

                while True:
                    line_start = reader.line_num + 1
                    try:
                        cells = self._next_row(reader, tracked_lines, line_start)
                    except StopIteration:
                        break
                    except _RowTooLarge as error:
                        buffer.add_error(
                            sku=None,
                            raw_payload=error.payload,
                            error_code=_RECORD_TOO_LARGE,
                            error_message=(
                                f"record at line {error.line_start} exceeds "
                                f"{self.max_row_bytes} bytes"
                            ),
                        )
                        if reader.line_num < error.line_start:
                            break
                        continue
                    except csv.Error as error:
                        line_end = reader.line_num
                        buffer.add_error(
                            sku=None,
                            raw_payload={
                                "line_start": line_start,
                                "line_end": line_end,
                                **tracked_lines.raw_payload(line_start, line_end),
                            },
                            error_code="csv_parse_error",
                            error_message=str(error),
                        )
                        if line_end < line_start:
                            break
                        continue

                    if not cells or all(not cell for cell in cells):
                        continue
                    raw_payload = safe_csv_payload(headers, cells)
                    if any(contains_surrogate_escape(cell) for cell in cells):
                        buffer.add_error(
                            sku=self._raw_sku(headers, cells),
                            raw_payload=raw_payload,
                            error_code="csv_invalid_utf8",
                            error_message=f"invalid UTF-8 in CSV record at line {line_start}",
                        )
                        continue
                    if len(cells) > len(headers):
                        buffer.add_error(
                            sku=self._raw_sku(headers, cells),
                            raw_payload=raw_payload,
                            error_code="csv_extra_columns",
                            error_message=f"record at line {line_start} has extra columns",
                        )
                        continue

                    row = dict(zip(headers, cells, strict=False))
                    normalized = {
                        field: self._cell(row.get(source_column), field)
                        for field, source_column in self.column_map.items()
                    }
                    try:
                        required = RequiredCSVFields.model_validate(normalized)
                        mapped_columns = set(self.column_map.values())
                        attributes = {
                            key: value for key, value in row.items() if key not in mapped_columns
                        }
                        item = RawPartnerItem.model_validate(
                            {
                                **required.model_dump(),
                                "store": self.store,
                                "attributes": attributes,
                            }
                        )
                    except ValidationError as error:
                        buffer.add_validation_errors(
                            sku=self._raw_sku(headers, cells),
                            raw_payload=raw_payload,
                            errors=error.errors(),
                        )
                        continue
                    yield item
        finally:
            buffer.flush()

    def _read_header(self, reader: Any) -> list[str]:
        """Read the header row under a fixed per-cell ceiling."""
        previous = csv.field_size_limit(MAX_HEADER_CELL_BYTES)
        try:
            header: list[str] = next(reader)
            return header
        finally:
            csv.field_size_limit(previous)

    def _next_row(
        self, reader: Any, tracked_lines: _TrackingTextLines, line_start: int
    ) -> list[str]:
        """Return the next logical record, or raise ``_RowTooLarge`` with truncation metadata.

        Oversize rows are detected from the raw bytes the reader actually consumed, before any
        cell is copied into a payload. The csv module's own per-field ceiling is raised to the
        row ceiling so a row only trips "too large" when it is genuinely over budget; genuine
        syntax errors keep their distinct ``csv_parse_error`` classification.
        """
        previous = csv.field_size_limit(self.max_row_bytes)
        bytes_before = tracked_lines.bytes_consumed
        try:
            cells: list[str] = next(reader)
        except csv.Error as error:
            line_end = max(reader.line_num, line_start)
            consumed = tracked_lines.bytes_consumed - bytes_before
            if consumed > self.max_row_bytes:
                raise _RowTooLarge(
                    line_start=line_start,
                    payload={
                        "line_start": line_start,
                        "line_end": line_end,
                        "max_row_bytes": self.max_row_bytes,
                        "byte_length": consumed,
                        "byte_length_known": True,
                        "reason": "row_size_limit",
                        **tracked_lines.raw_payload(line_start, line_end),
                    },
                ) from error
            raise
        finally:
            csv.field_size_limit(previous)

        row_bytes = _row_bytes(cells)
        if row_bytes > self.max_row_bytes:
            raise _RowTooLarge(
                line_start=line_start,
                payload={
                    "line_start": line_start,
                    "line_end": reader.line_num,
                    "max_row_bytes": self.max_row_bytes,
                    "byte_length": row_bytes,
                    "byte_length_known": True,
                    "column_count": len(cells),
                    # Only a bounded excerpt is retained; the record itself is not copied.
                    **tracked_lines.raw_payload(line_start, reader.line_num),
                },
            )
        return cells

    @contextmanager
    def _open_source(self) -> Iterator[TextIO]:
        if isinstance(self.source, (str, Path)):
            with Path(self.source).open(
                "r", encoding="utf-8-sig", errors="surrogateescape", newline=""
            ) as source:
                yield source
        else:
            yield self.source

    def _validate_column_map(self) -> None:
        if any(not isinstance(field, str) for field in self.column_map):
            raise ValueError("canonical CSV field names must be strings")
        unknown_fields = set(self.column_map) - set(_DEFAULT_COLUMNS)
        if unknown_fields:
            raise ValueError(f"unsupported canonical CSV fields: {sorted(unknown_fields)}")
        if not _REQUIRED_COLUMNS.issubset(self.column_map):
            raise ValueError("column_map must include sku, title, and price")
        if any(
            not isinstance(column, str) or not column.strip() for column in self.column_map.values()
        ):
            raise ValueError("source column names must be non-empty strings")
        if len(set(self.column_map.values())) != len(self.column_map):
            raise ValueError("canonical fields must map to distinct source columns")

    def _check_required_headers(self, headers: list[str], buffer: DeadLetterBuffer) -> None:
        absent = [
            self.column_map[field]
            for field in sorted(_REQUIRED_COLUMNS)
            if self.column_map[field] not in headers
        ]
        if absent:
            buffer.add_error(
                sku=None,
                raw_payload={"headers": headers},
                error_code="csv_missing_required_headers",
                error_message=f"required source columns are missing: {', '.join(absent)}",
            )
            raise AdapterFeedError("CSV is missing one or more required columns")

    @staticmethod
    def _cell(value: str | None, field: str) -> str | None:
        if value == "" and field in {"price", "quantity_text", "gtin", "source_updated_at"}:
            return None
        return value

    def _raw_sku(self, headers: list[str], cells: list[str]) -> str | None:
        column = self.column_map["sku"]
        if column not in headers:
            return None
        index = headers.index(column)
        if index >= len(cells) or contains_surrogate_escape(cells[index]):
            return None
        return safe_field_name(cells[index])
