"""Measure top-1 candidate ranking against the labeled resolution fixture."""

import json
from pathlib import Path

from basketdiff.resolution.scoring import score_candidate
from basketdiff.schemas import CanonicalProduct, RawPartnerItem
from basketdiff.units import normalize_quantity


def main() -> None:
    fixture = Path(__file__).parents[1] / "tests" / "fixtures" / "resolution_labeled.json"
    cases = json.loads(fixture.read_text(encoding="utf-8"))
    true_positive = false_positive = false_negative = 0
    for case in cases:
        item = RawPartnerItem.model_validate(case["item"])
        scores = []
        for candidate in case["candidates"]:
            product = CanonicalProduct(
                product_id=candidate["product_id"],
                name=candidate["name"],
                brand=candidate["brand"],
                quantity=normalize_quantity(candidate["quantity"]),
            )
            score = score_candidate(item, product)
            if score is not None:
                scores.append(score)
        scores.sort(key=lambda score: (-score.confidence, score.product_id))
        predicted = scores[0].product_id if scores else None
        if predicted == case["correct_product_id"]:
            true_positive += 1
        else:
            false_positive += predicted is not None
            false_negative += 1
    precision = true_positive / (true_positive + false_positive) if true_positive else 0.0
    recall = true_positive / (true_positive + false_negative) if true_positive else 0.0
    print(
        f"cases={len(cases)} top1_precision={precision:.3f} "
        f"top1_recall={recall:.3f} tp={true_positive} fp={false_positive} fn={false_negative}"
    )


if __name__ == "__main__":
    main()
