"""Typed domain failures with stable HTTP status mappings.

These errors subclass :class:`ValueError` so existing callers and tests that catch
``ValueError`` keep working while the API maps status codes by type instead of by
inspecting message substrings.
"""

from __future__ import annotations


class BasketDiffError(ValueError):
    """Base class for expected domain failures that carry an HTTP status."""

    status_code: int = 400
    code: str = "invalid_request"


class SourceOfferNotFoundError(BasketDiffError):
    """The requested substitute source offer is not present in the catalog."""

    status_code = 404
    code = "source_offer_not_found"


class SourceOfferNotOutOfStockError(BasketDiffError):
    """The requested substitute source offer is in stock, so ranking is invalid."""

    status_code = 409
    code = "source_offer_not_out_of_stock"
