"""Typed outputs for historical price and substitute queries."""

from datetime import datetime
from decimal import Decimal
from typing import Annotated

from pydantic import Field

from basketdiff.schemas.models import BasketDiffModel, NonEmptyString, PositiveDecimal, Unit

NonNegativeMoney = Annotated[Decimal, Field(ge=Decimal("0"))]
PositivePercent = Annotated[Decimal, Field(gt=Decimal("0"))]
PositiveRank = Annotated[int, Field(ge=1)]


class ShrinkflationEvent(BasketDiffModel):
    """A same-SKU SCD2 transition with less product and no lower total price."""

    store: NonEmptyString
    sku: NonEmptyString
    product_id: str | None
    previous_quantity: PositiveDecimal
    current_quantity: PositiveDecimal
    unit: Unit
    previous_price: NonNegativeMoney
    current_price: NonNegativeMoney
    effective_unit_price_increase_pct: PositivePercent
    changed_at: datetime


class ProductOffer(BasketDiffModel):
    """One current cross-store offer for a canonical product, ordered by unit price."""

    rank: PositiveRank
    store: NonEmptyString
    sku: NonEmptyString
    product_id: NonEmptyString
    title: NonEmptyString
    price: NonNegativeMoney
    quantity: PositiveDecimal
    unit: Unit
    price_per_100_base: NonNegativeMoney
    in_stock: bool
    source_updated_at: datetime | None = None


# Aliases for callers that describe the record by its scope rather than its shape.
CurrentProductOffer = ProductOffer
CanonicalProductOffer = ProductOffer


class SubstituteCandidate(BasketDiffModel):
    """One safe in-stock offer ordered by its price per 100 base units."""

    rank: PositiveRank
    store: NonEmptyString
    sku: NonEmptyString
    product_id: NonEmptyString
    product_name: NonEmptyString
    category: NonEmptyString
    price: NonNegativeMoney
    quantity: PositiveDecimal
    unit: Unit
    price_per_100_base: NonNegativeMoney
    allergens: frozenset[str]
    dietary_tags: frozenset[str]
