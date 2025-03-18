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


class StoreFreshness(BasketDiffModel):
    store: NonEmptyString
    last_clean_sync: datetime | None
    age_seconds: NonNegativeInt | None
    stale: bool


class FreshnessReport(BasketDiffModel):
    checked_at: datetime
    sla_seconds: PositiveInt
    healthy: bool
    stores: tuple[StoreFreshness, ...]
