"""SCD2 shrinkflation analysis and constraint-aware substitute ranking."""

from collections.abc import Iterable
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any, cast

from psycopg import Connection
from psycopg.pq import TransactionStatus

from basketdiff.db.analytics_models import (
    PriceChangeEvent,
    ProductOffer,
    ShrinkflationEvent,
    SubstituteCandidate,
)
from basketdiff.errors import SourceOfferNotFoundError, SourceOfferNotOutOfStockError
from basketdiff.schemas.models import NormalizedQuantity, Unit, price_per_100_base


def effective_unit_price_increase_percent(
    previous_price: Decimal,
    previous_quantity: Decimal,
    current_price: Decimal,
    current_quantity: Decimal,
) -> Decimal:
    """Calculate the exact Decimal unit-price delta for one valid shrink transition."""
    if previous_price <= 0 or previous_quantity <= 0 or current_quantity <= 0:
        raise ValueError("prices and quantities must be positive for shrinkflation math")
    if current_quantity >= previous_quantity:
        raise ValueError("current quantity must be smaller than previous quantity")
    if current_price < previous_price:
        raise ValueError("current price must be flat or higher for shrinkflation math")
    return (
        (current_price * previous_quantity) / (previous_price * current_quantity) - Decimal("1")
    ) * Decimal("100")


def find_shrinkflation(
    connection: Connection[tuple[Any, ...]],
    *,
    store: str | None = None,
    limit: int = 100,
    offset: int = 0,
) -> tuple[ShrinkflationEvent, ...]:
    """Return same-SKU SCD2 transitions with smaller packs and non-decreasing prices."""
    _require_idle(connection)
    if isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= 500:
        raise ValueError("limit must be between 1 and 500")
    if isinstance(offset, bool) or not isinstance(offset, int) or offset < 0:
        raise ValueError("offset must be a non-negative integer")
    if store is not None and (not isinstance(store, str) or not store.strip()):
        raise ValueError("store must be a non-empty string when provided")
    rows = connection.execute(
        """
        WITH ordered_versions AS (
            SELECT offer.*,
                   lag(base_qty) OVER history AS previous_quantity,
                   lag(base_unit) OVER history AS previous_unit,
                   lag(price) OVER history AS previous_price
            FROM store_offers_scd2 AS offer
            WHERE (%s::text IS NULL OR offer.store = %s)
            WINDOW history AS (
                PARTITION BY store, sku ORDER BY valid_from, offer_version_id
            )
        )
        SELECT store, sku, product_id, previous_quantity, base_qty, base_unit,
               previous_price, price, valid_from
        FROM ordered_versions
        WHERE previous_quantity IS NOT NULL
          AND base_qty IS NOT NULL
          AND previous_quantity > base_qty
          AND previous_unit = base_unit
          AND previous_price > 0
          AND price >= previous_price
        ORDER BY store, sku, valid_from, offer_version_id
        LIMIT %s OFFSET %s
        """,
        (store, store, limit, offset),
    ).fetchall()
    events: list[ShrinkflationEvent] = []
    for row in rows:
        increase = effective_unit_price_increase_percent(row[6], row[3], row[7], row[4])
        events.append(
            ShrinkflationEvent(
                store=row[0],
                sku=row[1],
                product_id=row[2],
                previous_quantity=row[3],
                current_quantity=row[4],
                unit=cast(Unit, row[5]),
                previous_price=row[6],
                current_price=row[7],
                effective_unit_price_increase_pct=increase,
                changed_at=row[8],
            )
        )
    return tuple(events)


def price_change_percent(previous_price: Decimal, current_price: Decimal) -> Decimal:
    """Return the signed percentage change from ``previous_price`` to ``current_price``."""
    if previous_price <= 0:
        raise ValueError("previous price must be positive for price-change math")
    if current_price < 0:
        raise ValueError("current price must be non-negative for price-change math")
    return (current_price - previous_price) / previous_price * Decimal("100")


def find_price_changes(
    connection: Connection[tuple[Any, ...]],
    *,
    store: str | None = None,
    direction: str | None = None,
    days: int | None = None,
    limit: int = 100,
    offset: int = 0,
) -> tuple[PriceChangeEvent, ...]:
    """Return recent same-SKU SCD2 transitions where the total price changed.

    Both increases and drops are returned, most recent first. ``direction`` may be
    ``"increase"`` or ``"decrease"`` to keep only one kind, and ``days`` limits results to
    transitions that changed within that many days. Transitions from a zero previous price
    are omitted because their percentage change is undefined.
    """
    _require_idle(connection)
    if isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= 500:
        raise ValueError("limit must be between 1 and 500")
    if isinstance(offset, bool) or not isinstance(offset, int) or offset < 0:
        raise ValueError("offset must be a non-negative integer")
    if store is not None and (not isinstance(store, str) or not store.strip()):
        raise ValueError("store must be a non-empty string when provided")
    normalized_direction: str | None = None
    if direction is not None:
        if not isinstance(direction, str) or not direction.strip():
            raise ValueError("direction must be 'increase' or 'decrease' when provided")
        normalized_direction = direction.strip().lower()
        if normalized_direction not in {"increase", "decrease"}:
            raise ValueError("direction must be 'increase' or 'decrease' when provided")
    cutoff: Any = None
    if days is not None:
        if isinstance(days, bool) or not isinstance(days, int) or days < 1:
            raise ValueError("days must be a positive integer when provided")
        cutoff = datetime.now(UTC) - timedelta(days=days)
    rows = connection.execute(
        """
        WITH ordered_versions AS (
            SELECT offer.*,
                   lag(price) OVER history AS previous_price,
                   lag(base_qty) OVER history AS previous_quantity
            FROM store_offers_scd2 AS offer
            WHERE (%s::text IS NULL OR offer.store = %s)
            WINDOW history AS (
                PARTITION BY store, sku ORDER BY valid_from, offer_version_id
            )
        )
        SELECT store, sku, product_id, title, previous_price, price,
               previous_quantity, base_qty, base_unit, valid_from
        FROM ordered_versions
        WHERE previous_price IS NOT NULL
          AND previous_price > 0
          AND price <> previous_price
          AND (%s::text IS NULL
               OR (%s = 'increase' AND price > previous_price)
               OR (%s = 'decrease' AND price < previous_price))
          AND (%s::timestamptz IS NULL OR valid_from >= %s::timestamptz)
        ORDER BY valid_from DESC, offer_version_id DESC, store, sku
        LIMIT %s OFFSET %s
        """,
        (
            store,
            store,
            normalized_direction,
            normalized_direction,
            normalized_direction,
            cutoff,
            cutoff,
            limit,
            offset,
        ),
    ).fetchall()
    events: list[PriceChangeEvent] = []
    for row in rows:
        change = row[5] - row[4]
        events.append(
            PriceChangeEvent(
                store=row[0],
                sku=row[1],
                product_id=row[2],
                title=row[3],
                previous_price=row[4],
                current_price=row[5],
                price_change=change,
                price_change_pct=price_change_percent(row[4], row[5]),
                direction="increase" if change > 0 else "decrease",
                previous_quantity=row[6],
                current_quantity=row[7],
                unit=cast(Unit, row[8]) if row[8] is not None else None,
                changed_at=row[9],
            )
        )
    return tuple(events)


# Descriptive aliases matching the read-query vocabulary used elsewhere.
get_price_changes = find_price_changes
list_price_changes = find_price_changes


def get_product_offers(
    connection: Connection[tuple[Any, ...]],
    product_id: str,
    *,
    limit: int = 100,
    offset: int = 0,
) -> tuple[ProductOffer, ...] | None:
    """Return current offers for a canonical product across stores, cheapest unit price first.

    Only current offers with a usable quantity can be ranked by price per 100 base units, so
    offers without one are omitted. Results are ordered by that unit price, then store and SKU
    for a deterministic tie-break, and paginated with a maximum page size of 500. Returns
    ``None`` when the canonical product does not exist.
    """
    _require_idle(connection)
    if isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= 500:
        raise ValueError("limit must be between 1 and 500")
    if isinstance(offset, bool) or not isinstance(offset, int) or offset < 0:
        raise ValueError("offset must be a non-negative integer")
    product = connection.execute(
        "SELECT 1 FROM canonical_products WHERE product_id = %s",
        (product_id,),
    ).fetchone()
    if product is None:
        return None
    rows = connection.execute(
        """
        SELECT store, sku, title, price, base_qty, base_unit, in_stock, source_updated_at
        FROM store_offers_scd2
        WHERE product_id = %s AND is_current
          AND base_qty IS NOT NULL AND base_qty > 0 AND base_unit IS NOT NULL
        """,
        (product_id,),
    ).fetchall()

    ranked: list[tuple[Decimal, str, str, ProductOffer]] = []
    for row in rows:
        store, sku, title, price, base_qty, base_unit, in_stock, source_updated_at = row
        unit = cast(Unit, base_unit)
        unit_price = price_per_100_base(
            price,
            NormalizedQuantity(amount=base_qty, unit=unit),
        )
        ranked.append(
            (
                unit_price,
                store,
                sku,
                ProductOffer(
                    rank=1,
                    store=store,
                    sku=sku,
                    product_id=product_id,
                    title=title,
                    price=price,
                    quantity=base_qty,
                    unit=unit,
                    price_per_100_base=unit_price,
                    in_stock=bool(in_stock),
                    source_updated_at=source_updated_at,
                ),
            )
        )
    ranked.sort(key=lambda item: (item[0], item[1], item[2]))

    offers: list[ProductOffer] = []
    for index, (_, _, _, offer) in enumerate(ranked[offset : offset + limit], start=1):
        offers.append(offer.model_copy(update={"rank": offset + index}))
    return tuple(offers)


# Descriptive aliases matching the ranking vocabulary used by ``rank_substitutes``.
rank_product_offers = get_product_offers
list_product_offers = get_product_offers


def rank_substitutes(
    connection: Connection[tuple[Any, ...]],
    store: str,
    sku: str,
    *,
    excluded_allergens: Iterable[str] = (),
    excluded_dietary_tags: Iterable[str] = (),
    limit: int = 100,
    offset: int = 0,
) -> tuple[SubstituteCandidate, ...]:
    """Rank current in-stock same-category offers, applying fail-closed tag exclusions.

    Both exclusion arguments are deny-lists. When a list is non-empty, only candidates with
    complete metadata for that dimension and no matching tag can be returned. Results are
    ordered by unit price, product ID, then SKU, and paginated with a maximum page size of 500.
    """
    _require_idle(connection)
    if isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= 500:
        raise ValueError("limit must be between 1 and 500")
    if isinstance(offset, bool) or not isinstance(offset, int) or offset < 0:
        raise ValueError("offset must be a non-negative integer")
    store = _required_identifier(store, "store")
    sku = _required_identifier(sku, "sku")
    allergens = _normalized_exclusions(excluded_allergens, "excluded_allergens")
    dietary_tags = _normalized_exclusions(excluded_dietary_tags, "excluded_dietary_tags")
    target = connection.execute(
        """
        SELECT offer.in_stock, offer.product_id, product.category, offer.base_unit
        FROM store_offers_scd2 AS offer
        LEFT JOIN canonical_products AS product ON product.product_id = offer.product_id
        WHERE offer.store = %s AND offer.sku = %s AND offer.is_current
        """,
        (store, sku),
    ).fetchone()
    if target is None:
        raise SourceOfferNotFoundError(f"current source offer does not exist: {store}/{sku}")
    in_stock, product_id, category, base_unit = target
    if in_stock:
        raise SourceOfferNotOutOfStockError(f"source offer is not OUT_OF_STOCK: {store}/{sku}")
    if product_id is None or category is None or base_unit is None:
        return ()

    rows = connection.execute(
        """
        WITH candidates AS (
            SELECT DISTINCT ON (product.product_id)
                   offer.store, offer.sku, product.product_id, product.name, product.category,
                   offer.price, offer.base_qty, offer.base_unit,
                   offer.price * 100 / offer.base_qty AS unit_price,
                   product.allergens, product.dietary_tags
            FROM store_offers_scd2 AS offer
            JOIN canonical_products AS product ON product.product_id = offer.product_id
            WHERE offer.store = %s AND offer.is_current AND offer.in_stock
              AND product.product_id <> %s
              AND product.category IS NOT NULL
              AND lower(btrim(product.category)) = lower(btrim(%s))
              AND offer.base_qty IS NOT NULL AND offer.base_qty > 0
              AND offer.base_unit = %s
              AND (
                  cardinality(%s::text[]) = 0
                  OR (
                      product.allergens_complete
                      AND NOT EXISTS (
                          SELECT 1 FROM jsonb_array_elements_text(product.allergens) tag(value)
                          WHERE lower(regexp_replace(btrim(tag.value), '^[a-z]{2}:', '', 'i'))
                                = ANY (%s::text[])
                      )
                  )
              )
              AND (
                  cardinality(%s::text[]) = 0
                  OR (
                      product.dietary_tags_complete
                      AND NOT EXISTS (
                          SELECT 1 FROM jsonb_array_elements_text(product.dietary_tags) tag(value)
                          WHERE lower(regexp_replace(btrim(tag.value), '^[a-z]{2}:', '', 'i'))
                                = ANY (%s::text[])
                      )
                  )
              )
            ORDER BY product.product_id,
                     offer.price * 100 / offer.base_qty,
                     offer.sku
        )
        SELECT store, sku, product_id, name, category, price, base_qty, base_unit,
               unit_price, allergens, dietary_tags
        FROM candidates
        ORDER BY unit_price, product_id, sku
        LIMIT %s OFFSET %s
        """,
        (
            store,
            product_id,
            category,
            base_unit,
            list(allergens),
            list(allergens),
            list(dietary_tags),
            list(dietary_tags),
            limit,
            offset,
        ),
    ).fetchall()
    return tuple(
        SubstituteCandidate(
            rank=offset + index,
            store=row[0],
            sku=row[1],
            product_id=row[2],
            product_name=row[3],
            category=row[4],
            price=row[5],
            quantity=row[6],
            unit=cast(Unit, row[7]),
            price_per_100_base=row[8],
            allergens=_tag_set(row[9]),
            dietary_tags=_tag_set(row[10]),
        )
        for index, row in enumerate(rows, start=1)
    )


def _require_idle(connection: Connection[tuple[Any, ...]]) -> None:
    if connection.info.transaction_status is not TransactionStatus.IDLE:
        raise RuntimeError("analytics queries require an idle connection")


def _required_identifier(value: str, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{field} must be a non-empty string")
    return value.strip()


def _normalized_exclusions(values: Iterable[str], field: str) -> tuple[str, ...]:
    if isinstance(values, str):
        raise ValueError(f"{field} must be an iterable of complete tag strings, not one string")
    try:
        iterator = iter(values)
    except TypeError as error:
        raise ValueError(f"{field} must be an iterable of tag strings") from error
    normalized: set[str] = set()
    for value in iterator:
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"{field} values must be non-empty strings")
        tag = value.strip().casefold()
        if len(tag) >= 3 and tag[2] == ":" and tag[:2].isascii() and tag[:2].isalpha():
            tag = tag[3:]
        if not tag:
            raise ValueError(f"{field} values must not be empty after locale-prefix removal")
        normalized.add(tag)
    return tuple(sorted(normalized))


def _tag_set(value: Any) -> frozenset[str]:
    if not isinstance(value, list):
        return frozenset()
    return frozenset(tag for tag in value if isinstance(tag, str) and tag.strip())
