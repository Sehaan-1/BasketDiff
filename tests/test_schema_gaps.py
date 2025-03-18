import pytest
from pydantic import ValidationError

from basketdiff.db.schema_gaps import find_schema_gaps
from basketdiff.schemas import SchemaGapObservation


def test_unknown_fields_capture_nested_paths_and_inferred_types() -> None:
    gaps = find_schema_gaps(
        "store-a",
        {"item": {"name": "Milk", "new_flag": True}},
        {"item", "item.name"},
    )
    assert len(gaps) == 1
    assert gaps[0].field_path == "item.new_flag"
    assert gaps[0].inferred_type == "boolean"
    assert gaps[0].sample_value is True


def test_unknown_fields_in_arrays_are_aggregated_by_path_and_type() -> None:
    gaps = find_schema_gaps(
        "store-a",
        {"offers": [{"sku": "1", "new_flag": True}, {"sku": "2", "new_flag": False}]},
        {"offers", "offers[].sku"},
    )
    assert len(gaps) == 1
    assert gaps[0].field_path == "offers[].new_flag"
    assert gaps[0].seen_count == 2
    assert gaps[0].sample_value is True


def test_unknown_complex_sample_is_bounded() -> None:
    gaps = find_schema_gaps("store-a", {"blob": "x" * 10000}, set())
    assert gaps[0].inferred_type == "string"
    assert isinstance(gaps[0].sample_value, dict)
    assert gaps[0].sample_value["truncated"] is True
    assert len(gaps[0].sample_value["preview"]) == 500


def test_non_json_values_and_oversized_manual_samples_are_rejected() -> None:
    with pytest.raises(ValueError, match="JSON-compatible"):
        find_schema_gaps("store-a", {"bad": object()}, set())
    with pytest.raises(ValidationError, match="4096"):
        SchemaGapObservation(
            store="store-a",
            field_path="bad",
            inferred_type="string",
            sample_value="x" * 5000,
        )
    with pytest.raises(ValidationError, match="JSON-compatible"):
        SchemaGapObservation(
            store="store-a",
            field_path="tuple",
            inferred_type="array",
            sample_value=(1, 2),
        )
