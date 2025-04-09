"""Bounded dead-letter buffering, payload budgeting, and Pydantic error projection."""

import base64
import json
import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any
from uuid import UUID

from basketdiff.adapters.base import DeadLetterSink
from basketdiff.schemas import DeadLetterRecord

#: Default ceiling for one serialized ``raw_payload``. Keeps a single oversized rejected row
#: from dominating the buffer, the flush transaction, and the stored ``jsonb`` value.
DEFAULT_MAX_PAYLOAD_BYTES = 16 * 1024
#: Default ceiling for everything one flush hands to the sink.
DEFAULT_MAX_BATCH_BYTES = 256 * 1024
#: Default ceiling for one adapter-held raw source document (for example a menu JSON tree).
DEFAULT_MAX_DOCUMENT_BYTES = 1024 * 1024

_MIN_BYTES = 256
_MAX_BYTES = 16 * 1024 * 1024
_MAX_DEPTH = 64
_TRUNCATION_KEY = "_basketdiff_truncated"


def _utf8_len(value: str) -> int:
    return len(value.encode("utf-8", errors="surrogatepass"))


def _safe_text(value: str) -> str:
    return value.encode("utf-8", errors="backslashreplace").decode("utf-8")


def encode_json(value: object) -> str:
    """Compact, key-sorted JSON text: a deterministic byte basis for payload budgeting."""
    return json.dumps(
        value,
        ensure_ascii=False,
        allow_nan=False,
        separators=(",", ":"),
        sort_keys=True,
    )


def payload_bytes(payload: Mapping[str, object]) -> int:
    """Return the UTF-8 byte size of a dead-letter payload as it will be stored."""
    return _utf8_len(encode_json(payload))


def measure_document(value: object) -> int:
    """Return the UTF-8 byte size of a raw source document before it is normalized.

    The size is a cheap structural measure rather than an exact serialization: strings count
    their UTF-8 length, containers add a small per-entry overhead, and nesting is bounded.
    Adapters use it to reject pathological input *before* deep-copying it into a payload.
    """
    return _measure(value, 0)


def _measure(value: object, depth: int) -> int:
    if depth > _MAX_DEPTH:
        return 32
    if isinstance(value, str):
        return _utf8_len(value)
    if value is None or isinstance(value, bool):
        return 8
    if isinstance(value, (int, float)):
        return 32
    if isinstance(value, Mapping):
        return 2 + sum(
            _measure(key, depth + 1) + _measure(child, depth + 1) for key, child in value.items()
        )
    if isinstance(value, (list, tuple)):
        return 2 + sum(_measure(child, depth + 1) + 1 for child in value)
    return 32


def _fit_string(
    candidate: dict[str, object], key: str, value: str, max_bytes: int
) -> tuple[str, bool]:
    """Return the longest head preview of ``value`` that keeps ``candidate`` within budget.

    Binary search over the raw prefix length rather than estimating JSON overhead, which varies
    with escaping. Returns the preview and whether the whole value fit.
    """
    lo, hi = 0, min(len(value), max_bytes)
    best = ""
    while lo <= hi:
        mid = (lo + hi) // 2
        preview = value[:mid]
        candidate[key] = preview
        if _utf8_len(encode_json(candidate)) <= max_bytes:
            best = preview
            lo = mid + 1
        else:
            hi = mid - 1
    candidate[key] = best
    return best, best == value


def _truncation_note(*, omitted_bytes: int, max_bytes: int) -> dict[str, object]:
    return {
        "reason": "payload_exceeds_adapter_limit",
        "omitted_bytes": omitted_bytes,
        "max_bytes": max_bytes,
    }


def bound_payload(
    payload: Mapping[str, object],
    max_bytes: int = DEFAULT_MAX_PAYLOAD_BYTES,
) -> dict[str, object]:
    """Return a JSON-safe payload whose serialized size is at most ``max_bytes``.

    Values are made JSON-compatible first (invalid UTF-8 is base64-encoded, non-finite
    numbers are labelled, unsupported types are named). Oversized payloads then shrink their
    largest values first: long strings keep a head preview sized to the remaining budget, and
    anything that still does not fit is dropped. A ``_basketdiff_truncated`` marker records
    the omitted byte count so a reader can tell that the stored payload is incomplete.
    """
    if not _MIN_BYTES <= max_bytes <= _MAX_BYTES:
        raise ValueError(f"max_bytes must be between {_MIN_BYTES} and {_MAX_BYTES}")
    safe = _safe_json_value(payload)
    if not isinstance(safe, dict):
        raise TypeError("dead-letter payload must be an object")

    original_size = _utf8_len(encode_json(safe))
    if original_size <= max_bytes:
        return safe

    # Seed the marker with the worst-case omitted count so the final (smaller or equal)
    # value can never grow the payload past the budget it was fitted to.
    safe[_TRUNCATION_KEY] = _truncation_note(omitted_bytes=original_size, max_bytes=max_bytes)
    while _utf8_len(encode_json(safe)) > max_bytes:
        candidates = [
            (key, _utf8_len(encode_json({key: value})))
            for key, value in safe.items()
            if key != _TRUNCATION_KEY
        ]
        if not candidates:
            break
        # Largest value first: freeing it buys the most room per operation.
        key, _ = max(candidates, key=lambda item: item[1])
        value = safe[key]
        if isinstance(value, str) and value:
            preview, intact = _fit_string(safe, key, value, max_bytes)
            if intact:
                break
            if not preview:
                del safe[key]
            continue
        del safe[key]

    omitted_bytes = max(original_size - _utf8_len(encode_json(safe)), 0)
    safe[_TRUNCATION_KEY] = _truncation_note(omitted_bytes=omitted_bytes, max_bytes=max_bytes)
    size = _utf8_len(encode_json(safe))
    if size > max_bytes:
        # The marker itself no longer fits: drop the remaining keys, smallest value last.
        for key in [key for key in safe if key != _TRUNCATION_KEY]:
            del safe[key]
        safe[_TRUNCATION_KEY] = _truncation_note(
            omitted_bytes=max(original_size - _utf8_len(encode_json(safe)), 0),
            max_bytes=max_bytes,
        )
        if _utf8_len(encode_json(safe)) > max_bytes:
            raise RuntimeError("bounded dead-letter payload still exceeds its byte budget")
    return safe


def _payload_summary(payload: object) -> dict[str, object]:
    """Shape-only stand-in for a payload that cannot be copied within its byte budget."""
    size = measure_document(payload)
    if isinstance(payload, Mapping):
        return {
            "keys": [str(key)[:200] for key in list(payload)[:100]],
            "entry_count": len(payload),
            "approximate_bytes": size,
        }
    if isinstance(payload, (list, tuple)):
        return {"entry_count": len(payload), "approximate_bytes": size}
    return {"value_type": type(payload).__name__, "approximate_bytes": size}


def _safe_json_value(value: object, depth: int = 0) -> object:
    if depth > _MAX_DEPTH:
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
    if isinstance(value, (list, tuple)):
        return [_safe_json_value(child, depth + 1) for child in value]
    if isinstance(value, Mapping):
        safe_mapping: dict[str, object] = {}
        for key, child in value.items():
            safe_key = str(_safe_json_value(key))
            safe_mapping[safe_key] = _safe_json_value(child, depth + 1)
        return safe_mapping
    return {"unsupported_value_type": type(value).__name__}


#: A payload this many times over budget is summarized instead of truncated. Truncation walks
#: and re-serializes the value, so past this point copying it is the larger cost.
SUMMARIZE_ABOVE_BUDGET_FACTOR = 64


def bounded_payload(
    payload: Mapping[str, object] | object,
    max_bytes: int = DEFAULT_MAX_PAYLOAD_BYTES,
) -> dict[str, object]:
    """Build a JSON-safe payload within ``max_bytes``, summarizing anything too large to copy.

    A payload whose exact serialization fits is returned normalized but otherwise intact.
    One that does not fit is bounded in place, keeping a head preview of its largest values.
    Only a document so large that copying it would itself be the cost (see
    ``SUMMARIZE_ABOVE_BUDGET_FACTOR``) is replaced by a shape summary, so a hostile source
    object is never duplicated at full size.
    """
    raw_size = measure_document(payload)
    if not isinstance(payload, Mapping) or (raw_size > max_bytes * SUMMARIZE_ABOVE_BUDGET_FACTOR):
        return {
            "truncated": True,
            "reason": "payload_too_large",
            "payload_summary": _payload_summary(payload),
            "approximate_bytes": raw_size,
        }
    return bound_payload(payload, max_bytes)


@dataclass(frozen=True, slots=True)
class RejectedRecord:
    """One buffer admission that was already written durably under its own error code."""

    original_error_code: str
    replaced_by: str


@dataclass(slots=True)
class DeadLetterBuffer:
    """Flush at fixed record *and* byte limits to bound memory and database write size.

    ``max_bytes`` caps one flush (what the sink is asked to persist). ``max_record_bytes``
    caps one record's payload. ``max_buffered_bytes`` caps everything held between flushes;
    once it is reached the buffer flushes early, and a single record that cannot fit flushes
    the buffer first so a flush is never starved.
    """

    sink: DeadLetterSink
    sync_run_id: UUID
    store: str
    batch_size: int = 100
    max_bytes: int = DEFAULT_MAX_BATCH_BYTES
    max_record_bytes: int = DEFAULT_MAX_PAYLOAD_BYTES
    max_buffered_bytes: int | None = None
    _buffer: list[DeadLetterRecord] = field(default_factory=list, init=False)
    _buffer_bytes: int = field(default=0, init=False)
    _write_failure: Exception | None = field(default=None, init=False)
    rejected: list[RejectedRecord] = field(default_factory=list, init=False)

    def __post_init__(self) -> None:
        if not 1 <= self.batch_size <= 1000:
            raise ValueError("batch_size must be between 1 and 1000")
        if not 1 <= self.max_bytes <= _MAX_BYTES:
            raise ValueError("max_bytes must be between 1 and the payload ceiling")
        if not _MIN_BYTES <= self.max_record_bytes <= _MAX_BYTES:
            raise ValueError("max_record_bytes must be between 256 and the payload ceiling")
        if self.max_buffered_bytes is not None and (
            not self.max_record_bytes <= self.max_buffered_bytes <= _MAX_BYTES
        ):
            raise ValueError("max_buffered_bytes must be between max_record_bytes and the ceiling")
        if self.max_record_bytes > self.max_bytes:
            raise ValueError("max_record_bytes must not exceed max_bytes")

    @property
    def buffered_bytes(self) -> int:
        """Current payload bytes held in memory (record metadata adds a small constant)."""
        return self._buffer_bytes

    def add_error(
        self,
        *,
        sku: str | None,
        raw_payload: dict[str, object] | object,
        error_code: str,
        error_message: str,
    ) -> None:
        safe_sku = _safe_text(sku).strip() if sku is not None else None
        # An unsafe or blank identifier is dropped rather than failing the whole record.
        if not safe_sku:
            safe_sku = None
        self._reject_unwritable(
            lambda: DeadLetterRecord(
                sync_run_id=self.sync_run_id,
                store=self.store,
                sku=safe_sku,
                raw_payload=bounded_payload(raw_payload, self.max_record_bytes),
                error_code=_safe_text(error_code).strip()[:128] or "unknown_error",
                error_message=_safe_text(error_message)[:2000],
            ),
            error_code=error_code,
            error_message=error_message,
        )

    def add_validation_errors(
        self,
        *,
        sku: str | None,
        raw_payload: dict[str, object] | object,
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
            self.sink.write_many(records)
        except Exception as error:
            self._write_failure = error
            raise
        self._buffer.clear()
        self._buffer_bytes = 0

    def _reject_unwritable(
        self,
        build: Any,
        *,
        error_code: str,
        error_message: str,
    ) -> None:
        """Admit one record, or record why the row was replaced by a rejection record."""
        try:
            record = build()
        except (TypeError, ValueError):
            # Even after bounding, this row is not persistable (for example not JSON-compatible).
            # Keep the failure visible under a stable code instead of aborting the whole feed.
            replacement = DeadLetterRecord(
                sync_run_id=self.sync_run_id,
                store=self.store,
                sku=None,
                raw_payload={
                    "rejected_error_code": error_code,
                    "error_message": _safe_text(error_message)[:2000],
                    "reason": "payload_not_json_compatible",
                },
                error_code="dead_letter_payload_rejected",
                error_message="dead-letter payload could not be stored and was replaced",
            )
            self.rejected.append(
                RejectedRecord(original_error_code=error_code, replaced_by=replacement.error_code)
            )
            self._admit(replacement)
            return
        self._admit(record)

    def _admit(self, record: DeadLetterRecord) -> None:
        record_bytes = payload_bytes(record.raw_payload)
        if record_bytes > self.max_bytes or (
            self._buffer_bytes and self._buffer_bytes + record_bytes > self.max_bytes
        ):
            # Either the buffer must be drained before this record fits, or it can never fit.
            self.flush()
        if record_bytes > self.max_bytes:
            raise RuntimeError("bounded dead-letter payload exceeded the batch byte limit")
        self._buffer.append(record)
        self._buffer_bytes += record_bytes
        if (
            len(self._buffer) >= self.batch_size
            or self._buffer_bytes >= self.max_bytes
            or (
                self.max_buffered_bytes is not None
                and self._buffer_bytes >= self.max_buffered_bytes
            )
        ):
            self.flush()
