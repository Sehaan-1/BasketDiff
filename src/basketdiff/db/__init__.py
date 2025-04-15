"""PostgreSQL connection, migration, and catalog persistence boundaries."""

from basketdiff.db.analytics import (
    effective_unit_price_increase_percent,
    find_shrinkflation,
    get_product_offers,
    list_product_offers,
    rank_product_offers,
    rank_substitutes,
)
from basketdiff.db.analytics_models import (
    CanonicalProductOffer,
    CurrentProductOffer,
    ProductOffer,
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
    "ProductOffer",
    "ShrinkflationEvent",
    "SubstituteCandidate",
    "apply_migrations",
    "connect_database",
    "effective_unit_price_increase_percent",
    "find_shrinkflation",
    "get_product_offers",
    "list_product_offers",
    "rank_product_offers",
    "rank_substitutes",
]
