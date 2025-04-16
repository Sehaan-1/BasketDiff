"""Deterministic replay of corrected dead-letter payloads."""

import logging
from typing import Any
from uuid import UUID

from psycopg import Connection

from basketdiff.db.repository import CatalogRepository, IngestionResult
from basketdiff.resolution.resolver import EntityResolver
from basketdiff.schemas.models import NormalizedQuantity, RawPartnerItem, StoreOffer
from basketdiff.units import QuantityParseError, normalize_quantity

logger = logging.getLogger(__name__)

_INPUT_FIELDS = {
    "sku",
    "title",
    "price",
    "quantity_text",
    "gtin",
    "source_updated_at",
    "attributes",
}


def validate_dead_letter_payload(
    store: str, payload: object
) -> tuple[RawPartnerItem, NormalizedQuantity | None]:
    """Validate one DLQ payload against the partner-item contract and quantity parser."""
    if not isinstance(payload, dict):
        raise ValueError("dead-letter payload must be a JSON object")
    attributes = payload.get("attributes", {})
    if not isinstance(attributes, dict):
        raise ValueError("dead-letter attributes must be a JSON object")
    extras = {
        key: value for key, value in payload.items() if key not in _INPUT_FIELDS and key != "store"
    }
    item_data: dict[str, Any] = {
        key: payload[key] for key in _INPUT_FIELDS - {"attributes"} if key in payload
    }
    item_data["store"] = store
    item_data["attributes"] = {**attributes, **extras}
    item = RawPartnerItem.model_validate(item_data)
    if item.price is None:
        raise ValueError(f"dead-letter SKU {item.sku!r} has no price")
    try:
        quantity = normalize_quantity(item.quantity_text) if item.quantity_text else None
    except QuantityParseError as error:
        raise ValueError(f"invalid quantity for SKU {item.sku!r}: {error}") from error
    return item, quantity


def load_pending_dead_letters(
    connection: Connection[tuple[Any, ...]], source_run_id: UUID
) -> list[tuple[int, str, Any, str]]:
    """Load pending DLQ rows for a run in stable ID order, ending the read transaction."""
    rows = connection.execute(
        """
        SELECT item.id, item.store, item.raw_payload, source.status
        FROM dlq_items AS item
        JOIN sync_runs AS source ON source.id = item.sync_run_id
        WHERE item.sync_run_id = %s AND item.replayed_at IS NULL
        ORDER BY item.id
        """,
        (source_run_id,),
    ).fetchall()
    connection.commit()
    if not rows:
        raise ValueError(f"no pending dead-letter records for run {source_run_id}")
    if any(row[3] not in {"COMPLETED", "FAILED"} for row in rows):
        raise ValueError("dead-letter replay requires a terminal source run")
    store = rows[0][1]
    if any(row[1] != store for row in rows):
        raise ValueError("dead-letter source run contains multiple stores")
    return [(row[0], row[1], row[2], row[3]) for row in rows]


def replay_dead_letters(
    connection: Connection[tuple[Any, ...]], source_run_id: UUID
) -> tuple[UUID, IngestionResult]:
    """Replay pending rows in stable ID order without treating them as a full snapshot.

    Every payload is validated and normalized before resolution begins. Resolver writes,
    replay offers, and DLQ markers then commit or roll back together.
    """
    rows = load_pending_dead_letters(connection, source_run_id)
    store = rows[0][1]

    validated_items: list[tuple[int, RawPartnerItem, NormalizedQuantity | None]] = []
    for item_id, row_store, payload, _ in rows:
        item, quantity = validate_dead_letter_payload(row_store, payload)
        validated_items.append((item_id, item, quantity))

    repository = CatalogRepository(connection)
    replay_run_id = repository.create_sync_run(store, run_type="DLQ_REPLAY")
    try:
        with connection.transaction():
            resolver = EntityResolver(connection)
            offers: list[StoreOffer] = []
            for _, item, quantity in validated_items:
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
                replay_dlq_item_ids=[row[0] for row in rows],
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
                "Could not mark failed DLQ replay run",
                extra={"sync_run_id": str(replay_run_id)},
            )
        raise

    return replay_run_id, result
