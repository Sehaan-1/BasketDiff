"""PostgreSQL connection, migration, and catalog persistence boundaries."""

from basketdiff.db.analytics import (
    effective_unit_price_increase_percent,
    find_price_changes,
    find_shrinkflation,
    get_price_changes,
    get_product_offers,
    list_price_changes,
    list_product_offers,
    price_change_percent,
    rank_product_offers,
    rank_substitutes,
)
from basketdiff.db.analytics_models import (
    CanonicalProductOffer,
    CurrentProductOffer,
    PriceChangeAlert,
    PriceChangeEvent,
    ProductOffer,
    RecentPriceChange,
    ShrinkflationEvent,
    SubstituteCandidate,
)
from basketdiff.db.circuit_breaker import CircuitBreakerPolicy, FeedQualityMetrics
from basketdiff.db.connection import connect_database
from basketdiff.db.migrations import apply_migrations
from basketdiff.db.repository import CatalogRepository, IngestionResult

__all__ = [
    "CanonicalProductOffer",
    "CatalogRepository",
    "CircuitBreakerPolicy",
    "CurrentProductOffer",
    "FeedQualityMetrics",
    "IngestionResult",
    "PriceChangeAlert",
    "PriceChangeEvent",
    "ProductOffer",
    "RecentPriceChange",
    "ShrinkflationEvent",
    "SubstituteCandidate",
    "apply_migrations",
    "connect_database",
    "effective_unit_price_increase_percent",
    "find_price_changes",
    "find_shrinkflation",
    "get_price_changes",
    "get_product_offers",
    "list_price_changes",
    "list_product_offers",
    "price_change_percent",
    "rank_product_offers",
    "rank_substitutes",
]
