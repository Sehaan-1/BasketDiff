"""Typed records for the public read API."""

from datetime import datetime
from decimal import Decimal
from typing import Annotated

from pydantic import Field

from basketdiff.schemas.models import BasketDiffModel, NonEmptyString, Unit

PositiveInt = Annotated[int, Field(ge=1)]
NonNegativeInt = Annotated[int, Field(ge=0)]


class OfferHistoryRecord(BasketDiffModel):
    offer_version_id: PositiveInt
    sync_run_id: str
    store: NonEmptyString
    sku: NonEmptyString
    product_id: NonEmptyString | None
    title: NonEmptyString
    price: Decimal
    base_qty: Decimal | None
    base_unit: Unit | None
    pack_count: int | None
    in_stock: bool
    source_updated_at: datetime | None
    valid_from: datetime
    valid_to: datetime | None
    is_current: bool


class SchemaGapItem(BasketDiffModel):
    store: NonEmptyString
    field_path: NonEmptyString
    inferred_type: str
    sample_value: object
    seen_count: PositiveInt
    first_seen_at: datetime
    last_seen_at: datetime


class SchemaGapPage(BasketDiffModel):
    items: tuple[SchemaGapItem, ...]
    total: NonNegativeInt
    limit: PositiveInt
    offset: NonNegativeInt


class SchemaChangeField(BasketDiffModel):
    """One newly seen unmapped field sent by a partner/store."""

    store: NonEmptyString
    field_path: NonEmptyString
    inferred_type: str
    sample_value: object
    seen_count: PositiveInt
    first_seen_at: datetime
    last_seen_at: datetime


class PartnerSchemaChanges(BasketDiffModel):
    """Schema-change fields grouped by the partner/store that sent them."""

    store: NonEmptyString
    fields: tuple[SchemaChangeField, ...] = ()
    field_count: NonNegativeInt = 0
    total_seen_count: NonNegativeInt = 0


class PartnerSchemaChangeReport(BasketDiffModel):
    """Concise report of schema-gap observations, grouped by partner/store."""

    generated_at: datetime
    since: datetime | None = None
    total_fields: NonNegativeInt = 0
    total_stores: NonNegativeInt = 0
    total_seen_count: NonNegativeInt = 0
    truncated: bool = False
    partners: tuple[PartnerSchemaChanges, ...] = ()


class StoreFreshness(BasketDiffModel):
    store: NonEmptyString
    last_clean_sync: datetime | None
    age_seconds: NonNegativeInt | None
    stale: bool
    # Per-store integration scorecard for the latest sync run (by run order).
    # Fields default so older constructions/consumers stay valid; the
    # freshness query always populates them from sync_runs/dlq_items/schema_gaps.
    latest_run_id: str | None = None
    latest_run_status: str | None = None
    latest_run_started_at: datetime | None = None
    # Offers the latest run accepted (validated/staged or applied); see
    # get_freshness_report for the exact derivation.
    accepted_count: NonNegativeInt = 0
    # Rows the latest run rejected to the DLQ.
    rejected_count: NonNegativeInt = 0
    # Primary (first) reason code of the most recent run with quarantine
    # reasons; the full ordered codes are kept in last_quarantine_reasons.
    last_quarantine_reason: str | None = None
    last_quarantine_reasons: tuple[str, ...] = ()
    # Distinct schema-gap observations (store, field_path, inferred_type)
    # recorded for this store.
    schema_gap_count: NonNegativeInt = 0


class FreshnessReport(BasketDiffModel):
    checked_at: datetime
    sla_seconds: PositiveInt
    healthy: bool
    stores: tuple[StoreFreshness, ...]
