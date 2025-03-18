import json
from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError

from basketdiff.resolution.scoring import score_candidate
from basketdiff.schemas import CanonicalProduct, RawPartnerItem
from basketdiff.units import normalize_quantity


@pytest.fixture(scope="module")
def labeled_cases() -> list[dict[str, Any]]:
    fixture = Path(__file__).parent / "fixtures" / "resolution_labeled.json"
    value = json.loads(fixture.read_text(encoding="utf-8"))
    assert isinstance(value, list)
    return value


def test_labeled_candidates_rank_correct_product_first(labeled_cases: list[dict[str, Any]]) -> None:
    correct = 0
    for case in labeled_cases:
        item = RawPartnerItem.model_validate(case["item"])
        scores = []
        for candidate in case["candidates"]:
            product = CanonicalProduct(
                product_id=candidate["product_id"],
                name=candidate["name"],
                brand=candidate["brand"],
                quantity=normalize_quantity(candidate["quantity"]),
            )
            score = score_candidate(item, product, trigram_similarity=0.8)
            if score is not None:
                scores.append(score)
        ranked = sorted(scores, key=lambda candidate: (-candidate.confidence, candidate.product_id))
        correct += bool(ranked and ranked[0].product_id == case["correct_product_id"])
    assert correct == len(labeled_cases)


def test_score_is_stable_and_exposes_each_signal() -> None:
    item = RawPartnerItem(
        store="store-a",
        sku="sku-a",
        title="Amul Taaza Toned Milk 500 ml",
        quantity_text="500 ml",
        attributes={"brand": "Amul"},
    )
    product = CanonicalProduct(
        product_id="p1",
        name="Amul Taaza Toned Milk 500 ml",
        brand="Amul",
        quantity=normalize_quantity("500 ml"),
    )
    score = score_candidate(item, product, trigram_similarity=0.9)
    assert score is not None
    assert score.confidence == 0.98
    assert score.token_similarity == 1.0
    assert score.brand_similarity == 1.0
    assert score.size_similarity == 1.0
    assert score.trigram_similarity == 0.9


def test_unit_family_mismatch_is_not_a_candidate() -> None:
    item = RawPartnerItem(
        store="store-a",
        sku="milk",
        title="Fresh milk",
        quantity_text="500 ml",
    )
    product = CanonicalProduct(
        product_id="mass-product",
        name="Fresh milk",
        quantity=normalize_quantity("500 g"),
    )
    assert score_candidate(item, product) is None


def test_incoming_quantity_requires_candidate_quantity_for_guard() -> None:
    item = RawPartnerItem(
        store="store-a",
        sku="milk",
        title="Fresh milk",
        quantity_text="500 ml",
    )
    product = CanonicalProduct(product_id="unknown-size", name="Fresh milk")
    assert score_candidate(item, product) is None


def test_malformed_quantity_is_not_scored() -> None:
    item = RawPartnerItem(
        store="store-a",
        sku="milk",
        title="Fresh milk",
        quantity_text="500 mystery",
    )
    product = CanonicalProduct(product_id="milk", name="Fresh milk")
    assert score_candidate(item, product) is None


def test_empty_size_only_titles_do_not_count_as_title_match() -> None:
    item = RawPartnerItem(
        store="store-a",
        sku="size-only",
        title="500 g",
        quantity_text="500 g",
    )
    product = CanonicalProduct(
        product_id="size-only",
        name="500 g",
        quantity=normalize_quantity("500 g"),
    )
    score = score_candidate(item, product)
    assert score is not None
    assert score.token_similarity == 0.0


def test_invalid_trigram_score_is_rejected() -> None:
    item = RawPartnerItem(store="store-a", sku="1", title="Milk")
    product = CanonicalProduct(product_id="p1", name="Milk")
    with pytest.raises(ValueError, match="trigram_similarity"):
        score_candidate(item, product, trigram_similarity=1.1)


def test_gtin_boundary_rejects_bad_checksum_and_non_ascii_digits() -> None:
    with pytest.raises(ValidationError):
        RawPartnerItem(store="store-a", sku="1", title="Milk", gtin="4006381333932")
    with pytest.raises(ValidationError):
        RawPartnerItem(store="store-a", sku="1", title="Milk", gtin="４００６３８１３３３９３１")
    item = RawPartnerItem(store="store-a", sku="1", title="Milk", gtin="4006381333931")
    assert item.gtin == "4006381333931"
