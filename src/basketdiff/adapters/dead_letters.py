"""Bounded dead-letter buffering and Pydantic error projection."""

import base64
import math
from collections.abc import Mapping, Sequence
from typing import Any
from uuid import UUID

from basketdiff.adapters.base import DeadLetterSink
from basketdiff.schemas import DeadLetterRecord


def _safe_json_value(value: object, depth: int = 0) -> object:
    if depth > 64:
        return {"truncated": "maximum nesting exceeded"}
    if isinstance(value, str):
        try:
            value.encode("utf-8")
        except UnicodeEncodeError:
            raw = value.encode("utf-8", errors="surrogatepass")
            return {"invalid_unicode_base64": base64.b64encode(raw).decode("ascii")}
        return value
    if value is None or isinstance(value, (bool, int)):
        return value
    if isinstance(value, float):
        return value if math.isfinite(value) else {"non_finite_number": repr(value)}
    if isinstance(value, list):
        return [_safe_json_value(child, depth + 1) for child in value]
    if isinstance(value, Mapping):
        safe_mapping: dict[str, object] = {}
        for key, child in value.items():
            safe_key = str(_safe_json_value(key))
            safe_mapping[safe_key] = _safe_json_value(child, depth + 1)
        return safe_mapping
    return {"unsupported_value_type": type(value).__name__}


def _safe_text(value: str) -> str:
    return value.encode("utf-8", errors="backslashreplace").decode("utf-8")


class DeadLetterBuffer:
    """Flush at a fixed record limit to cap memory and amortize database transactions."""

    def __init__(
        self,
        sink: DeadLetterSink,
        sync_run_id: UUID,
        store: str,
        batch_size: int = 100,
    ) -> None:
        if not 1 <= batch_size <= 1000:
            raise ValueError("batch_size must be between 1 and 1000")
        self._sink = sink
        self._sync_run_id = sync_run_id
        self._store = store
        self._batch_size = batch_size
        self._buffer: list[DeadLetterRecord] = []
        self._write_failure: Exception | None = None

    def add_error(
        self,
        *,
        sku: str | None,
        raw_payload: dict[str, object],
        error_code: str,
        error_message: str,
    ) -> None:
        safe_sku = _safe_text(sku) if sku is not None else None
        if safe_sku is not None and safe_sku != sku:
            safe_sku = None
        safe_payload_value = _safe_json_value(raw_payload)
        if not isinstance(safe_payload_value, dict):
            raise TypeError("dead-letter payload must be an object")
        self._buffer.append(
            DeadLetterRecord(
                sync_run_id=self._sync_run_id,
                store=self._store,
                sku=safe_sku,
                raw_payload=safe_payload_value,
                error_code=error_code,
                error_message=_safe_text(error_message)[:2000],
            )
        )
        if len(self._buffer) >= self._batch_size:
            self.flush()

    def add_validation_errors(
        self,
        *,
        sku: str | None,
        raw_payload: dict[str, object],
        errors: Sequence[Mapping[str, Any]],
    ) -> None:
        for error in errors:
            raw_location = error.get("loc", ())
            location = ".".join(str(part) for part in raw_location)
            message = str(error.get("msg", "Pydantic validation failed"))
            self.add_error(
                sku=sku,
                raw_payload=raw_payload,
                error_code=str(error.get("type", "validation_error")),
                error_message=f"{location}: {message}" if location else message,
            )

    def flush(self) -> None:
        if self._write_failure is not None:
            raise self._write_failure
        if not self._buffer:
            return
        records = tuple(self._buffer)
        try:
            self._sink.write_many(records)
        except Exception as error:
            self._write_failure = error
            raise
        self._buffer.clear()
