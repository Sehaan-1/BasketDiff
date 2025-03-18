"""Pure extraction of unknown keys from partner JSON-shaped payloads."""

import json
import math
from collections.abc import Collection, Mapping
from typing import Literal, TypeAlias

from basketdiff.schemas.models import SchemaGapObservation

JsonObject: TypeAlias = Mapping[str, object]
JsonKind: TypeAlias = Literal["null", "boolean", "integer", "number", "string", "array", "object"]
_MAX_SAMPLE_BYTES = 4096


def _validate_json(value: object, depth: int = 0) -> None:
    if depth > 64:
        raise ValueError("partner payload nesting must not exceed 64 levels")
    if value is None or isinstance(value, (str, bool, int)):
        return
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError("partner payload must contain only JSON-compatible values")
        return
    if isinstance(value, list):
        for child in value:
            _validate_json(child, depth + 1)
        return
    if isinstance(value, Mapping):
        if any(not isinstance(key, str) or not key for key in value):
            raise ValueError("partner object keys must be non-empty strings")
        for child in value.values():
            _validate_json(child, depth + 1)
        return
    raise ValueError("partner payload must contain only JSON-compatible values")


def _inferred_type(value: object) -> JsonKind:
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, int):
        return "integer"
    if isinstance(value, float):
        return "number"
    if isinstance(value, str):
        return "string"
    if isinstance(value, list):
        return "array"
    if isinstance(value, Mapping):
        return "object"
    raise ValueError("partner payload must contain only JSON-compatible values")


def _bounded_sample(value: object) -> object:
    try:
        serialized = json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
    except (TypeError, ValueError) as error:
        raise ValueError("partner payload must contain only JSON-compatible values") from error
    if len(serialized.encode("utf-8")) <= _MAX_SAMPLE_BYTES:
        return value
    return {"preview": serialized[:500], "truncated": True}


def find_schema_gaps(
    store: str,
    payload: JsonObject,
    mapped_paths: Collection[str],
) -> tuple[SchemaGapObservation, ...]:
    """Collect unmapped paths while descending only through known fields.

    Paths use dotted object keys and ``[]`` for array elements, for example
    ``offers[].price``. Parent paths must be listed when traversing nested values.
    Repeated unknown keys in arrays are aggregated by path and inferred type.
    """
    if not isinstance(store, str) or not store.strip():
        raise ValueError("store must be a non-empty string")
    if not isinstance(payload, Mapping):
        raise ValueError("partner payload must be a JSON object")
    _validate_json(payload)
    if any(not isinstance(path, str) for path in mapped_paths):
        raise ValueError("mapped paths must be strings")
    normalized_paths = {path.strip().strip(".") for path in mapped_paths if path.strip().strip(".")}
    observations: dict[tuple[str, str], SchemaGapObservation] = {}

    def visit(value: object, path: str) -> None:
        if isinstance(value, Mapping):
            for key, child in value.items():
                if not isinstance(key, str) or not key:
                    raise ValueError("partner object keys must be non-empty strings")
                child_path = f"{path}.{key}" if path else key
                descendant_prefixes = (child_path + ".", child_path + "[].")
                has_mapped_descendant = any(
                    candidate.startswith(descendant_prefixes) for candidate in normalized_paths
                )
                if child_path in normalized_paths or has_mapped_descendant:
                    visit(child, child_path)
                    continue
                kind = _inferred_type(child)
                identity = (child_path, kind)
                existing = observations.get(identity)
                if existing is None:
                    observations[identity] = SchemaGapObservation(
                        store=store,
                        field_path=child_path,
                        inferred_type=kind,
                        sample_value=_bounded_sample(child),
                    )
                else:
                    observations[identity] = existing.model_copy(
                        update={"seen_count": existing.seen_count + 1}
                    )
        elif isinstance(value, list):
            for child in value:
                if isinstance(child, Mapping):
                    visit(child, path + "[]")

    visit(payload, "")
    return tuple(observations[key] for key in sorted(observations))
