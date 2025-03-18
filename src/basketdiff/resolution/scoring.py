"""Pure title, trigram, brand, and size scoring for fuzzy product candidates."""

import re
from decimal import Decimal

from basketdiff.resolution.models import CandidateScore
from basketdiff.schemas import CanonicalProduct, NormalizedQuantity, RawPartnerItem
from basketdiff.units import QuantityParseError, normalize_quantity

_TOKEN_PATTERN = re.compile(r"[^\W_]+", re.UNICODE)
_SIZE_OR_COUNT = re.compile(r"\d+(?:\.\d+)?(?:mg|kg|g|ml|l|pcs?|pieces?|count)?$")
_PACKAGING_AND_GLUE = {
    "and",
    "bag",
    "bottle",
    "box",
    "can",
    "of",
    "pack",
    "packet",
    "pouch",
    "jar",
    "tetra",
    "tetrapack",
    "mg",
    "g",
    "kg",
    "ml",
    "l",
    "pc",
    "pcs",
    "piece",
    "pieces",
    "count",
    "ct",
}
_TITLE_WEIGHT = 0.35
_TRIGRAM_WEIGHT = 0.20
_BRAND_WEIGHT = 0.25
_SIZE_WEIGHT = 0.20


def extract_brand(item: RawPartnerItem) -> str | None:
    """Read a brand from common adapter attributes without guessing from the title."""
    attributes = item.attributes
    value = attributes.get("brand")
    if value is None:
        value = attributes.get("brands")
    if value is None:
        value = attributes.get("brands_tags")
    if isinstance(value, str) and value.strip():
        return value.strip()
    if isinstance(value, list):
        brands = [brand.strip() for brand in value if isinstance(brand, str) and brand.strip()]
        return (
            " ".join(re.sub(r"^[a-z]{2}:", "", brand, flags=re.IGNORECASE) for brand in brands)
            if brands
            else None
        )
    return None


def _tokens(text: str | None, brand: str | None) -> set[str]:
    if not text:
        return set()
    brand_tokens = (
        set(_TOKEN_PATTERN.findall(re.sub(r"^[a-z]{2}:", "", brand.casefold()))) if brand else set()
    )
    tokens: set[str] = set()
    for token in _TOKEN_PATTERN.findall(text.casefold().replace("en:", "")):
        if token in _PACKAGING_AND_GLUE or _SIZE_OR_COUNT.fullmatch(token):
            continue
        if token in brand_tokens:
            continue
        tokens.add(token)
    return tokens


def _jaccard(left: set[str], right: set[str]) -> float:
    if not left and not right:
        return 0.0
    if not left or not right:
        return 0.0
    return len(left & right) / len(left | right)


def _item_quantity(item: RawPartnerItem) -> NormalizedQuantity | None:
    if item.quantity_text is None or not item.quantity_text.strip():
        return None
    try:
        return normalize_quantity(item.quantity_text)
    except QuantityParseError:
        return None


def score_candidate(
    item: RawPartnerItem,
    product: CanonicalProduct,
    *,
    trigram_similarity: float | None = None,
) -> CandidateScore | None:
    """Score available signals; return None for unit-family mismatches or unknown size guards.

    Title-token Jaccard is weighted 0.35, trigram similarity 0.20, brand-token Jaccard
    0.25, and relative size closeness 0.20. Missing brand/size/trigram signals are omitted
    and the remaining weights are normalized. A known incoming quantity cannot be compared
    with a candidate lacking a normalized quantity because the unit-family guard could not
    be verified.
    """
    if trigram_similarity is not None and not 0.0 <= trigram_similarity <= 1.0:
        raise ValueError("trigram_similarity must be between 0 and 1")

    item_quantity = _item_quantity(item)
    if item.quantity_text and item.quantity_text.strip() and item_quantity is None:
        return None
    product_quantity = product.quantity
    if item_quantity is not None and product_quantity is None:
        return None
    if (
        item_quantity is not None
        and product_quantity is not None
        and item_quantity.unit != product_quantity.unit
    ):
        return None

    item_brand = extract_brand(item)
    title_similarity = _jaccard(
        _tokens(item.title, item_brand),
        _tokens(product.name, product.brand),
    )
    brand_similarity: float | None = None
    if item_brand and product.brand:
        brand_similarity = _jaccard(
            set(_TOKEN_PATTERN.findall(item_brand.casefold().replace("en:", ""))),
            set(_TOKEN_PATTERN.findall(product.brand.casefold().replace("en:", ""))),
        )
    size_similarity: float | None = None
    if item_quantity is not None and product_quantity is not None:
        denominator = max(item_quantity.amount, product_quantity.amount)
        size_similarity = float(
            Decimal("1") - abs(item_quantity.amount - product_quantity.amount) / denominator
        )

    weighted_score = _TITLE_WEIGHT * title_similarity
    total_weight = _TITLE_WEIGHT
    if trigram_similarity is not None:
        bounded_trigram = min(1.0, max(0.0, trigram_similarity))
        weighted_score += _TRIGRAM_WEIGHT * bounded_trigram
        total_weight += _TRIGRAM_WEIGHT
    if brand_similarity is not None:
        weighted_score += _BRAND_WEIGHT * brand_similarity
        total_weight += _BRAND_WEIGHT
    if size_similarity is not None:
        weighted_score += _SIZE_WEIGHT * size_similarity
        total_weight += _SIZE_WEIGHT

    return CandidateScore(
        product_id=product.product_id,
        product_name=product.name,
        confidence=round(weighted_score / total_weight, 4),
        token_similarity=round(title_similarity, 4),
        brand_similarity=(round(brand_similarity, 4) if brand_similarity is not None else None),
        size_similarity=(round(size_similarity, 4) if size_similarity is not None else None),
        trigram_similarity=(
            round(trigram_similarity, 4) if trigram_similarity is not None else None
        ),
    )
