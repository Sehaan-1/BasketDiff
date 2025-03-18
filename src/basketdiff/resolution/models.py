"""Typed decisions and score components returned by entity resolution."""

from typing import Annotated, Literal

from pydantic import Field

from basketdiff.schemas.models import BasketDiffModel, NonEmptyString

Confidence = Annotated[float, Field(ge=0.0, le=1.0)]
ResolutionDecision = Literal["OVERRIDE", "EXACT_GTIN", "AUTO_LINK", "REVIEW", "CREATE_NEW"]


class CandidateScore(BasketDiffModel):
    """One candidate's normalized evidence and combined confidence."""

    product_id: NonEmptyString
    product_name: NonEmptyString
    confidence: Confidence
    token_similarity: Confidence | None = None
    brand_similarity: Confidence | None = None
    size_similarity: Confidence | None = None
    trigram_similarity: Confidence | None = None


class ResolutionResult(BasketDiffModel):
    """A resolver decision; product_id is set only for a safe or newly created match."""

    decision: ResolutionDecision
    product_id: str | None
    confidence: Confidence
    candidates: tuple[CandidateScore, ...] = ()
    reason: NonEmptyString
