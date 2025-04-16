"""Safe operator workflow for inspecting DLQ rows and replaying corrected payloads.

Corrections arrive in a file instead of ad-hoc ``UPDATE dlq_items`` statements. Every
correction is validated against the pending rows before anything is written, the
original ``raw_payload`` is never overwritten, and the corrected payload, operator,
reason, and corrections-file hash are recorded on the DLQ row in the same transaction
that applies the replay run -- so the audit trail cannot diverge from the replay.
"""

import hashlib
import json
import logging
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any
from uuid import UUID

from psycopg import Connection
from psycopg.types.json import Jsonb

from basketdiff.db.replay import load_pending_dead_letters, validate_dead_letter_payload
from basketdiff.db.repository import CatalogRepository, IngestionResult
from basketdiff.resolution.resolver import EntityResolver
from basketdiff.schemas.models import (
    BasketDiffModel,
    NormalizedQuantity,
    RawPartnerItem,
    StoreOffer,
)

logger = logging.getLogger(__name__)

MAX_CORRECTIONS_BYTES = 16 * 1024 * 1024
MAX_CORRECTIONS = 1000
MAX_CORRECTED_BY_LENGTH = 128
MAX_CORRECTION_REASON_LENGTH = 500

_INSPECTION_METADATA = {
    "dlq_id",
    "id",
    "sync_run_id",
    "error_code",
    "error_message",
    "created_at",
    "replayed_at",
    "replay_run_id",
    "corrected_payload",
    "corrected_by",
    "correction_reason",
    "correction_file_sha256",
    "corrected_at",
}


class DeadLetterInspection(BasketDiffModel):
    """One DLQ row as shown by ``basketdiff dlq-inspect``."""

    id: int
    sync_run_id: UUID | None
    store: str
    sku: str | None
    raw_payload: dict[str, Any]
    error_code: str
    error_message: str
    created_at: datetime
    replayed_at: datetime | None = None
    replay_run_id: UUID | None = None
    corrected_payload: dict[str, Any] | None = None
    corrected_by: str | None = None
    correction_reason: str | None = None
    correction_file_sha256: str | None = None
    corrected_at: datetime | None = None


@dataclass(frozen=True)
class CorrectedReplayPlan:
    """Validated corrections ready to apply; building a plan writes nothing."""

    source_run_id: UUID
    store: str
    items: tuple[tuple[int, RawPartnerItem, NormalizedQuantity | None], ...]
    pending_remaining: int


def list_dead_letters(
    connection: Connection[tuple[Any, ...]],
    source_run_id: UUID,
    *,
    pending_only: bool = True,
    limit: int = 100,
) -> list[DeadLetterInspection]:
    """List DLQ rows for one run in stable ID order, newest corrections included."""
    if not 1 <= limit <= 1000:
        raise ValueError("limit must be between 1 and 1000")
    rows = connection.execute(
        """
        SELECT id, sync_run_id, store, sku, raw_payload, error_code, error_message,
               created_at, replayed_at, replay_run_id, corrected_payload,
               corrected_by, correction_reason, correction_file_sha256, corrected_at
        FROM dlq_items
        WHERE sync_run_id = %s AND (%s OR replayed_at IS NULL)
        ORDER BY id
        LIMIT %s
        """,
        (source_run_id, pending_only, limit),
    ).fetchall()
    connection.commit()
    return [
        DeadLetterInspection.model_validate(dict(zip(_inspection_columns(), row, strict=True)))
        for row in rows
    ]


def _inspection_columns() -> tuple[str, ...]:
    return (
        "id",
        "sync_run_id",
        "store",
        "sku",
        "raw_payload",
        "error_code",
        "error_message",
        "created_at",
        "replayed_at",
        "replay_run_id",
        "corrected_payload",
        "corrected_by",
        "correction_reason",
        "correction_file_sha256",
        "corrected_at",
    )


def _entry_payload(entry: dict[str, Any], label: str) -> tuple[int, dict[str, Any]]:
    raw_id = entry.get("dlq_id", entry.get("id"))
    if isinstance(raw_id, bool) or not isinstance(raw_id, int) or raw_id < 1:
        raise ValueError(f"{label}: dlq_id must be a positive integer")
    payload = entry.get("payload", entry.get("corrected_payload", entry.get("raw_payload")))
    if payload is None:
        payload = {key: value for key, value in entry.items() if key not in _INSPECTION_METADATA}
    if not isinstance(payload, dict) or not payload:
        raise ValueError(f"{label}: corrected payload must be a non-empty JSON object")
    if "_basketdiff_truncated" in payload or payload.get("truncated") is True:
        raise ValueError(
            f"{label}: payload is a truncated DLQ excerpt and cannot be replayed; "
            "supply the complete corrected payload"
        )
    return raw_id, payload


def parse_corrections(text: str) -> dict[int, dict[str, Any]]:
    """Parse corrections as JSONL, a JSON array, or ``{"corrections": [...]}``.

    Each entry names a pending DLQ row by ``dlq_id`` (``id`` from ``dlq-inspect``
    output also works) and carries the full corrected payload under ``payload``,
    ``raw_payload``, or as flat payload fields. Duplicate IDs are rejected so a
    file can never quietly apply one correction twice.
    """
    if len(text.encode("utf-8")) > MAX_CORRECTIONS_BYTES:
        raise ValueError(f"corrections file exceeds {MAX_CORRECTIONS_BYTES} bytes")
    if not text.strip():
        raise ValueError("corrections file is empty")
    entries: list[Any]
    try:
        parsed = json.loads(text)
    except json.JSONDecodeError:
        entries = []
        for line_number, line in enumerate(text.splitlines(), start=1):
            if not line.strip():
                continue
            try:
                entries.append(json.loads(line))
            except json.JSONDecodeError as error:
                raise ValueError(
                    f"corrections line {line_number}: invalid JSON: {error}"
                ) from error
    else:
        if isinstance(parsed, dict) and isinstance(parsed.get("corrections"), list):
            entries = parsed["corrections"]
        elif isinstance(parsed, list):
            entries = parsed
        elif isinstance(parsed, dict):
            entries = [parsed]
        else:
            raise ValueError("corrections must be a JSON object, array, or JSONL lines")
    if not entries:
        raise ValueError("corrections file contains no entries")
    if len(entries) > MAX_CORRECTIONS:
        raise ValueError(f"corrections file has more than {MAX_CORRECTIONS} entries")

    corrections: dict[int, dict[str, Any]] = {}
    for index, entry in enumerate(entries, start=1):
        if not isinstance(entry, dict):
            raise ValueError(f"correction {index}: entry must be a JSON object")
        dlq_id, payload = _entry_payload(entry, f"correction {index}")
        if dlq_id in corrections:
            raise ValueError(f"correction {index}: duplicate dlq_id {dlq_id}")
        corrections[dlq_id] = payload
    return corrections


def load_corrections_file(path: Path) -> tuple[dict[int, dict[str, Any]], str]:
    """Read a corrections file, returning the corrections and their SHA-256 hash."""
    raw = path.read_bytes()
    if len(raw) > MAX_CORRECTIONS_BYTES:
        raise ValueError(f"corrections file exceeds {MAX_CORRECTIONS_BYTES} bytes")
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError as error:
        raise ValueError("corrections file must be UTF-8") from error
    return parse_corrections(text), hashlib.sha256(raw).hexdigest()


def plan_corrected_replay(
    connection: Connection[tuple[Any, ...]],
    source_run_id: UUID,
    corrections: dict[int, dict[str, Any]],
) -> CorrectedReplayPlan:
    """Validate every correction against the pending rows without writing anything."""
    if not corrections:
        raise ValueError("no corrected payloads supplied")
    rows = load_pending_dead_letters(connection, source_run_id)
    store = rows[0][1]
    pending_ids = {row[0] for row in rows}
    unknown = sorted(set(corrections) - pending_ids)
    if unknown:
        raise ValueError(
            f"corrections reference DLQ ids that are not pending for run {source_run_id}: "
            f"{unknown} (unknown, already replayed, or from another run)"
        )

    items: list[tuple[int, RawPartnerItem, NormalizedQuantity | None]] = []
    seen_skus: set[str] = set()
    for dlq_id in sorted(corrections):
        payload = corrections[dlq_id]
        if "store" in payload and payload["store"] != store:
            raise ValueError(
                f"correction for DLQ id {dlq_id}: store {payload['store']!r} "
                f"does not match the DLQ row store {store!r}"
            )
        item, quantity = validate_dead_letter_payload(store, payload)
        if item.sku in seen_skus:
            raise ValueError(f"correction for DLQ id {dlq_id}: duplicate SKU {item.sku!r} in file")
        seen_skus.add(item.sku)
        items.append((dlq_id, item, quantity))
    return CorrectedReplayPlan(
        source_run_id=source_run_id,
        store=store,
        items=tuple(items),
        pending_remaining=len(rows) - len(items),
    )


def _audit_value(value: str, label: str, max_length: int) -> str:
    cleaned = value.strip()
    if not cleaned or len(cleaned) > max_length:
        raise ValueError(f"{label} is required and must be at most {max_length} characters")
    return cleaned


def replay_corrected_dead_letters(
    connection: Connection[tuple[Any, ...]],
    source_run_id: UUID,
    corrections: dict[int, dict[str, Any]],
    *,
    corrected_by: str,
    correction_reason: str,
    corrections_sha256: str,
) -> tuple[UUID, IngestionResult, CorrectedReplayPlan]:
    """Replay only the corrected subset, recording the correction audit trail atomically.

    The original ``raw_payload`` is left untouched. All corrections are validated
    before a replay run is created; the correction columns and the replay offers
    then commit together, and uncorrected rows stay pending.
    """
    corrected_by = _audit_value(corrected_by, "corrected_by", MAX_CORRECTED_BY_LENGTH)
    correction_reason = _audit_value(
        correction_reason, "correction_reason", MAX_CORRECTION_REASON_LENGTH
    )
    if not corrections_sha256.strip():
        raise ValueError("corrections_sha256 is required")
    plan = plan_corrected_replay(connection, source_run_id, corrections)

    repository = CatalogRepository(connection)
    replay_run_id = repository.create_sync_run(plan.store, run_type="DLQ_REPLAY")
    try:
        with connection.transaction():
            for dlq_id, _, _ in plan.items:
                updated = connection.execute(
                    """
                    UPDATE dlq_items
                    SET corrected_payload = %s, corrected_by = %s, correction_reason = %s,
                        correction_file_sha256 = %s, corrected_at = clock_timestamp()
                    WHERE id = %s AND sync_run_id = %s AND replayed_at IS NULL
                    """,
                    (
                        Jsonb(corrections[dlq_id]),
                        corrected_by,
                        correction_reason,
                        corrections_sha256,
                        dlq_id,
                        source_run_id,
                    ),
                )
                if updated.rowcount != 1:
                    raise ValueError(
                        f"DLQ id {dlq_id} is no longer pending for run {source_run_id}"
                    )
            resolver = EntityResolver(connection)
            offers: list[StoreOffer] = []
            for _, item, quantity in plan.items:
                resolution = resolver.resolve_in_transaction(item)
                assert item.price is not None
                offers.append(
                    StoreOffer(
                        store=item.store,
                        sku=item.sku,
                        product_id=resolution.product_id,
                        title=item.title,
                        price=item.price,
                        quantity=quantity,
                        source_updated_at=item.source_updated_at,
                    )
                )
            result = repository.ingest_batch(
                replay_run_id,
                offers,
                replay_dlq_item_ids=[dlq_id for dlq_id, _, _ in plan.items],
                _allow_ambient_transaction=True,
            )
            if result.quarantined:
                raise ValueError(
                    f"DLQ replay was quarantined: {', '.join(result.quarantine_reasons)}"
                )
    except Exception as error:
        try:
            repository.fail_sync_run(replay_run_id, error)
        except Exception:
            logger.exception(
                "Could not mark failed corrected DLQ replay run",
                extra={"sync_run_id": str(replay_run_id)},
            )
        raise
    return replay_run_id, result, plan
