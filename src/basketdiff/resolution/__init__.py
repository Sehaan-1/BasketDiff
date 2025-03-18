"""Hybrid product entity-resolution contracts and services."""

from basketdiff.resolution.models import CandidateScore, ResolutionResult
from basketdiff.resolution.resolver import EntityResolver
from basketdiff.resolution.scoring import extract_brand, score_candidate

__all__ = [
    "CandidateScore",
    "EntityResolver",
    "ResolutionResult",
    "extract_brand",
    "score_candidate",
]
