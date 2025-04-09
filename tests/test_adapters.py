from collections.abc import Sequence
from decimal import Decimal
from io import StringIO
from pathlib import Path
from uuid import uuid4

import httpx
import pytest
from pydantic import ValidationError

from basketdiff.adapters import (
    AdapterFeedError,
    BaseStoreAdapter,
    MenuJSONAdapter,
    OpenFoodFactsAdapter,
    SupermarketCSVAdapter,
)
from basketdiff.adapters.dead_letters import DeadLetterBuffer
from basketdiff.schemas import DeadLetterRecord, RawPartnerItem

_FIXTURES = Path(__file__).parents[1] / "fixtures"


class RecordingDeadLetterSink:
    def __init__(self) -> None:
        self.batches: list[tuple[DeadLetterRecord, ...]] = []

    def write_many(self, records: Sequence[DeadLetterRecord]) -> None:
        self.batches.append(tuple(records))

    @property
    def records(self) -> list[DeadLetterRecord]:
        return [record for batch in self.batches for record in batch]


def test_dead_letter_sink_failure_is_not_retried_or_swallowed() -> None:
    class FailingSink:
        calls = 0

        def write_many(self, records: Sequence[DeadLetterRecord]) -> None:
            self.calls += 1
            raise OSError("storage unavailable")

    sink = FailingSink()
    buffer = DeadLetterBuffer(sink, uuid4(), "store-a", batch_size=1)
    with pytest.raises(OSError, match="storage unavailable"):
        buffer.add_error(
            sku=None,
            raw_payload={"price": "bad"},
            error_code="decimal_parsing",
            error_message="invalid price",
        )
    with pytest.raises(OSError, match="storage unavailable"):
        buffer.flush()
    assert sink.calls == 1


def test_all_adapters_satisfy_the_streaming_protocol() -> None:
    sink = RecordingDeadLetterSink()
    run_id = uuid4()
    csv_adapter = SupermarketCSVAdapter(
        StringIO("sku,title,price\n1,Tea,10\n"),
        store="shop",
        sync_run_id=run_id,
        dead_letter_sink=sink,
    )
    menu_adapter = MenuJSONAdapter(
        {"categories": []},
        store="cafe",
        sync_run_id=run_id,
        dead_letter_sink=sink,
    )
    client = httpx.Client(
        transport=httpx.MockTransport(
            lambda request: httpx.Response(200, json={"page_count": 0, "products": []})
        )
    )
    off_adapter = OpenFoodFactsAdapter(
        sync_run_id=run_id,
        dead_letter_sink=sink,
        client=client,
    )
    assert isinstance(csv_adapter, BaseStoreAdapter)
    assert isinstance(menu_adapter, BaseStoreAdapter)
    assert isinstance(off_adapter, BaseStoreAdapter)
    client.close()


def test_openfoodfacts_retries_429_then_isolates_product_validation_errors() -> None:
    page = (_FIXTURES / "openfoodfacts_page.json").read_text(encoding="utf-8")
    attempts = 0

    def respond(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return httpx.Response(429, request=request)
        return httpx.Response(
            200, content=page, headers={"Content-Type": "application/json"}, request=request
        )

    client = httpx.Client(transport=httpx.MockTransport(respond))
    sink = RecordingDeadLetterSink()
    with OpenFoodFactsAdapter(
        sync_run_id=uuid4(),
        dead_letter_sink=sink,
        client=client,
        retry_max_wait_seconds=0,
    ) as adapter:
        items = list(adapter.fetch_stream())
    client.close()

    assert attempts == 2
    assert len(items) == 1
    item = items[0]
    assert item.sku == "4006381333931"
    assert item.gtin == "4006381333931"
    assert item.title == "Test Cereal"
    assert item.price is None
    assert item.attributes["allergens_tags"] == ["en:gluten"]
    assert item.attributes["labels_tags"] == ["en:organic"]
    assert {record.error_code for record in sink.records} == {"value_error", "string_type"}


def test_openfoodfacts_invalid_json_is_dead_lettered_before_failing() -> None:
    client = httpx.Client(
        transport=httpx.MockTransport(
            lambda request: httpx.Response(200, text="not-json", request=request)
        )
    )
    sink = RecordingDeadLetterSink()
    adapter = OpenFoodFactsAdapter(
        sync_run_id=uuid4(),
        dead_letter_sink=sink,
        client=client,
        retry_max_wait_seconds=0,
    )

    with pytest.raises(AdapterFeedError):
        list(adapter.fetch_stream())

    client.close()
    assert len(sink.records) == 1
    assert sink.records[0].error_code == "openfoodfacts_invalid_json"
    assert sink.records[0].raw_payload == {"response_preview": "not-json"}


def test_supermarket_csv_routes_invalid_rows_and_broken_utf8_to_dlq() -> None:
    sink = RecordingDeadLetterSink()
    adapter = SupermarketCSVAdapter(
        _FIXTURES / "supermarket_dirty.csv",
        store="supermarket-a",
        sync_run_id=uuid4(),
        dead_letter_sink=sink,
    )
    items = list(adapter.fetch_stream())

    assert len(items) == 1
    assert items[0].sku == "sku-1"
    assert items[0].price == Decimal("40.00")
    assert items[0].attributes["stock"] == "in_stock"
    assert {record.error_code for record in sink.records} == {
        "decimal_type",
        "decimal_parsing",
        "value_error",
        "csv_invalid_utf8",
    }
    broken_utf8 = next(record for record in sink.records if record.error_code == "csv_invalid_utf8")
    assert "invalid_utf8_base64" in broken_utf8.raw_payload["title"]


def test_supermarket_csv_parse_error_is_dead_lettered_and_reader_recovers() -> None:
    sink = RecordingDeadLetterSink()
    adapter = SupermarketCSVAdapter(
        StringIO('sku,title,price\nsku-bad,"Bad"tail,10\nsku-good,Tea,12\n'),
        store="supermarket-a",
        sync_run_id=uuid4(),
        dead_letter_sink=sink,
    )

    items = list(adapter.fetch_stream())

    assert [item.sku for item in items] == ["sku-good"]
    assert len(sink.records) == 1
    assert sink.records[0].error_code == "csv_parse_error"
    assert sink.records[0].raw_payload["raw_lines_base64"]


def test_supermarket_csv_streams_ten_thousand_rows_and_bounds_dlq_batches() -> None:
    row_count = 10_000
    lines = ["sku,title,price"]
    lines.extend(f"sku-{index},Tea {index},10.50" for index in range(row_count))
    sink = RecordingDeadLetterSink()
    adapter = SupermarketCSVAdapter(
        StringIO("\n".join(lines)),
        store="supermarket-a",
        sync_run_id=uuid4(),
        dead_letter_sink=sink,
        dlq_batch_size=64,
    )

    assert sum(1 for _ in adapter.fetch_stream()) == row_count
    assert sink.records == []

    invalid_lines = ["sku,title,price"]
    invalid_lines.extend(f"sku-{index},Tea {index},bad-price" for index in range(205))
    invalid_sink = RecordingDeadLetterSink()
    invalid_adapter = SupermarketCSVAdapter(
        StringIO("\n".join(invalid_lines)),
        store="supermarket-a",
        sync_run_id=uuid4(),
        dead_letter_sink=invalid_sink,
        dlq_batch_size=64,
    )
    assert list(invalid_adapter.fetch_stream()) == []
    assert [len(batch) for batch in invalid_sink.batches] == [64, 64, 64, 13]


def test_menu_adapter_flattens_categories_variants_modifiers_and_windows() -> None:
    sink = RecordingDeadLetterSink()
    adapter = MenuJSONAdapter(
        _FIXTURES / "menu_dirty.json",
        store="restaurant-a",
        sync_run_id=uuid4(),
        dead_letter_sink=sink,
    )
    items = list(adapter.fetch_stream())

    assert [item.sku for item in items] == ["tea:small", "tea:large", "espresso"]
    assert [item.title for item in items[:2]] == [
        "Masala Chai — Small",
        "Masala Chai — Large",
    ]
    assert items[0].attributes["category_path"] == "Drinks"
    assert items[0].quantity_text == "250 ml"
    assert items[1].quantity_text == "400 ml"
    assert items[0].attributes["modifiers"] == [
        {"group": "Milk choice", "name": "Oat milk", "sku": "oat", "price": "20.00"}
    ]
    assert items[0].attributes["availability_windows"] == [
        {
            "scope": "item",
            "days": ["mon", "tue"],
            "start": "08:00",
            "end": "12:00",
        }
    ]
    assert items[2].attributes["availability"] is True
    assert {record.error_code for record in sink.records} == {
        "menu_item_type",
        "string_type",
        "decimal_type",
    }


def test_malformed_menu_json_is_dead_lettered_before_failing() -> None:
    sink = RecordingDeadLetterSink()
    adapter = MenuJSONAdapter(
        StringIO('{"categories": ['),
        store="restaurant-a",
        sync_run_id=uuid4(),
        dead_letter_sink=sink,
    )

    with pytest.raises(AdapterFeedError):
        list(adapter.fetch_stream())

    assert len(sink.records) == 1
    assert sink.records[0].error_code == "menu_invalid_json"
    assert sink.records[0].raw_payload["json_preview"] == '{"categories": ['


def test_adapter_preserves_all_pydantic_error_codes_for_one_record() -> None:
    with pytest.raises(ValidationError) as error:
        RawPartnerItem.model_validate(
            {"store": "store-a", "sku": "sku", "title": "milk", "gtin": "4006381333932"}
        )
    assert [issue["type"] for issue in error.value.errors()] == ["value_error"]


def test_dlq_records_require_valid_json_and_error_codes() -> None:
    with pytest.raises(ValidationError):
        DeadLetterRecord(
            sync_run_id=uuid4(),
            store="store-a",
            raw_payload={"bad": object()},
            error_code="csv_parse_error",
            error_message="failed",
        )


# --- Dead-letter payload byte bounds ------------------------------------------------------


def _serialized_bytes(payload: object) -> int:
    import json

    return len(
        json.dumps(payload, ensure_ascii=False, separators=(",", ":"), sort_keys=True).encode(
            "utf-8"
        )
    )


def test_bound_payload_leaves_a_payload_that_fits_untouched() -> None:
    from basketdiff.adapters.dead_letters import bound_payload

    payload = {"sku": "sku-1", "price": "not-a-price"}
    assert bound_payload(payload, max_bytes=4096) == payload


def test_bound_payload_truncates_oversized_values_with_explicit_metadata() -> None:
    from basketdiff.adapters.dead_letters import bound_payload

    payload = {"sku": "sku-1", "title": "x" * 200_000, "price": "not-a-price"}
    bounded = bound_payload(payload, max_bytes=4096)

    assert _serialized_bytes(bounded) <= 4096
    # Small values that make the row diagnosable survive.
    assert bounded["sku"] == "sku-1"
    assert bounded["price"] == "not-a-price"
    # The large value keeps a truncated head and the marker records the loss.
    assert len(bounded["title"]) < 200_000
    marker = bounded["_basketdiff_truncated"]
    assert marker["reason"] == "payload_exceeds_adapter_limit"
    assert marker["max_bytes"] == 4096
    assert marker["omitted_bytes"] > 190_000


def test_bound_payload_honours_budget_for_many_and_multibyte_fields() -> None:
    from basketdiff.adapters.dead_letters import bound_payload

    many = {f"column_{index}": "y" * 5_000 for index in range(20)}
    bounded_many = bound_payload(many, max_bytes=2048)
    assert _serialized_bytes(bounded_many) <= 2048
    assert "_basketdiff_truncated" in bounded_many

    multibyte = bound_payload({"title": "₹" * 50_000}, max_bytes=1024)
    assert _serialized_bytes(multibyte) <= 1024

    # Escaping-heavy input (quotes/newlines/backslashes) can grow when serialized.
    escaped = bound_payload({"raw": '"\n\t\\' * 20_000}, max_bytes=1024)
    assert _serialized_bytes(escaped) <= 1024


def test_bounded_payload_summarizes_a_document_too_large_to_copy() -> None:
    from basketdiff.adapters.dead_letters import bounded_payload, measure_document

    monster = {f"field_{index}": ["z" * 1000] * 50 for index in range(50)}
    assert measure_document(monster) > 4096 * 64  # above the summarize threshold
    summarized = bounded_payload(monster, max_bytes=4096)

    assert summarized["truncated"] is True
    assert summarized["reason"] == "payload_too_large"
    assert summarized["approximate_bytes"] == measure_document(monster)
    assert summarized["payload_summary"]["entry_count"] == 50
    # The shape summary is tiny; nothing close to the original document is retained.
    assert _serialized_bytes(summarized) < 4096


def test_bounded_payload_truncates_a_payload_above_budget_but_below_summarize() -> None:
    from basketdiff.adapters.dead_letters import bounded_payload

    # ~100 KiB against a 2 KiB budget: over budget but well under the summarize threshold,
    # so the diagnostic keys must be kept rather than replaced by a bare shape summary.
    bounded = bounded_payload(
        {"sku": "sku-0", "title": "y" * 100_000, "price": "not-a-price"}, max_bytes=2048
    )

    assert _serialized_bytes(bounded) <= 2048
    assert bounded["sku"] == "sku-0"
    assert bounded["price"] == "not-a-price"
    assert bounded["_basketdiff_truncated"]["reason"] == "payload_exceeds_adapter_limit"


def test_dead_letter_buffer_flushes_on_bytes_before_the_record_limit() -> None:
    sink = RecordingDeadLetterSink()
    buffer = DeadLetterBuffer(
        sink,
        uuid4(),
        "store-a",
        batch_size=100,
        max_bytes=2048,
        max_record_bytes=1024,
        max_buffered_bytes=2048,
    )

    for index in range(10):
        buffer.add_error(
            sku=f"sku-{index}",
            raw_payload={"sku": f"sku-{index}", "notes": "n" * 900},
            error_code="value_error",
            error_message="too long",
        )
    buffer.flush()

    # Never more than the batch ceiling is handed to the sink, and fewer than batch_size
    # records per flush: the byte budget, not the count, is the binding constraint.
    assert all(len(batch) < 100 for batch in sink.batches)
    assert all(
        sum(_serialized_bytes(record.raw_payload) for record in batch) <= 2048
        for batch in sink.batches
    )
    assert len(sink.records) == 10
    # Every buffered record is bounded on its own too.
    assert all(_serialized_bytes(record.raw_payload) <= 1024 for record in sink.records)


def test_dead_letter_buffer_labels_hostile_values_instead_of_dropping_the_row() -> None:
    sink = RecordingDeadLetterSink()
    buffer = DeadLetterBuffer(sink, uuid4(), "store-a", batch_size=10)

    class Opaque:
        pass

    buffer.add_error(
        sku="sku-1",
        raw_payload={"value": Opaque(), "nested": {1: object()}},
        error_code="value_error",
        error_message="not serializable",
    )
    buffer.flush()

    # An unserializable value is labelled in place; the row and its error code survive, which
    # keeps the rejection diagnosable instead of replacing the whole record.
    assert len(sink.records) == 1
    record = sink.records[0]
    assert record.error_code == "value_error"
    assert record.raw_payload["value"] == {"unsupported_value_type": "Opaque"}
    assert "1" in record.raw_payload["nested"]


def test_dead_letter_buffer_replaces_a_row_that_cannot_form_a_valid_record() -> None:
    sink = RecordingDeadLetterSink()
    buffer = DeadLetterBuffer(sink, uuid4(), "store-a", batch_size=10)

    # An adapter handing over a blank error message cannot satisfy the record contract; the
    # buffer keeps the evidence under a stable code instead of aborting the feed.
    buffer.add_error(
        sku="sku-1",
        raw_payload={"sku": "sku-1"},
        error_code="value_error",
        error_message="   ",
    )
    buffer.flush()

    assert len(sink.records) == 1
    record = sink.records[0]
    assert record.error_code == "dead_letter_payload_rejected"
    assert record.raw_payload["rejected_error_code"] == "value_error"
    assert buffer.rejected[0].original_error_code == "value_error"


def test_dead_letter_buffer_drops_a_blank_or_unsafe_sku_but_keeps_the_record() -> None:
    sink = RecordingDeadLetterSink()
    buffer = DeadLetterBuffer(sink, uuid4(), "store-a", batch_size=10)

    buffer.add_error(
        sku="  ",
        raw_payload={"sku": ""},
        error_code="value_error",
        error_message="blank sku",
    )
    buffer.flush()

    assert sink.records[0].sku is None


def test_dead_letter_buffer_rejects_invalid_byte_limits() -> None:
    sink = RecordingDeadLetterSink()
    with pytest.raises(ValueError, match="max_bytes"):
        DeadLetterBuffer(sink, uuid4(), "store-a", max_bytes=0)
    with pytest.raises(ValueError, match="max_record_bytes"):
        DeadLetterBuffer(sink, uuid4(), "store-a", max_record_bytes=8)
    with pytest.raises(ValueError, match="max_record_bytes must not exceed max_bytes"):
        DeadLetterBuffer(sink, uuid4(), "store-a", max_bytes=1024, max_record_bytes=4096)
    with pytest.raises(ValueError, match="max_buffered_bytes"):
        DeadLetterBuffer(
            sink, uuid4(), "store-a", max_bytes=4096, max_record_bytes=1024, max_buffered_bytes=8
        )


def test_csv_oversized_record_is_dead_lettered_without_retaining_it() -> None:
    sink = RecordingDeadLetterSink()
    oversized_cell = "x" * 200_000
    csv_data = f'sku,title,price\nsku-huge,"{oversized_cell}",10.00\nsku-good,Tea,12.00\n'
    adapter = SupermarketCSVAdapter(
        StringIO(csv_data),
        store="supermarket-a",
        sync_run_id=uuid4(),
        dead_letter_sink=sink,
        max_row_bytes=8 * 1024,
    )

    items = list(adapter.fetch_stream())

    # The oversized row does not abort the feed; the following good row still streams.
    assert [item.sku for item in items] == ["sku-good"]
    assert len(sink.records) == 1
    record = sink.records[0]
    assert record.error_code == "csv_record_too_large"
    assert record.raw_payload["max_row_bytes"] == 8 * 1024
    assert record.raw_payload["byte_length"] > 8 * 1024
    assert record.raw_payload["truncated"] is True
    # Only a bounded excerpt of the raw row is stored, never the whole cell.
    assert _serialized_bytes(record.raw_payload) <= 16 * 1024


def test_csv_oversized_record_that_trips_the_field_ceiling_is_still_classified() -> None:
    sink = RecordingDeadLetterSink()
    # A single unquoted 300 KiB cell exceeds the row budget as the reader consumes it.
    csv_data = "sku,title,price\nsku-huge," + "y" * 300_000 + ",10.00\nsku-good,Tea,12.00\n"
    adapter = SupermarketCSVAdapter(
        StringIO(csv_data),
        store="supermarket-a",
        sync_run_id=uuid4(),
        dead_letter_sink=sink,
        max_row_bytes=4 * 1024,
    )

    items = list(adapter.fetch_stream())

    assert [item.sku for item in items] == ["sku-good"]
    assert [record.error_code for record in sink.records] == ["csv_record_too_large"]
    assert sink.records[0].raw_payload["truncated"] is True


def test_csv_genuine_parse_error_keeps_its_own_error_code() -> None:
    sink = RecordingDeadLetterSink()
    adapter = SupermarketCSVAdapter(
        StringIO('sku,title,price\nsku-bad,"Bad"tail,10\nsku-good,Tea,12\n'),
        store="supermarket-a",
        sync_run_id=uuid4(),
        dead_letter_sink=sink,
        max_row_bytes=8 * 1024,
    )

    assert [item.sku for item in adapter.fetch_stream()] == ["sku-good"]
    assert [record.error_code for record in sink.records] == ["csv_parse_error"]


def test_menu_root_document_over_the_input_limit_is_rejected_with_metadata() -> None:
    sink = RecordingDeadLetterSink()
    huge_menu = {
        "categories": [
            {
                "name": "Drinks",
                "items": [
                    {"id": f"item-{index}", "name": "Tea", "price": "10.00", "notes": "x" * 4000}
                    for index in range(200)
                ],
            }
        ]
    }
    adapter = MenuJSONAdapter(
        huge_menu,
        store="restaurant-a",
        sync_run_id=uuid4(),
        dead_letter_sink=sink,
        max_document_bytes=16 * 1024,
    )

    with pytest.raises(AdapterFeedError, match="input limit"):
        list(adapter.fetch_stream())

    assert len(sink.records) == 1
    record = sink.records[0]
    assert record.error_code == "menu_document_too_large"
    assert record.raw_payload["reason"] == "menu_document_too_large"
    assert record.raw_payload["approximate_bytes"] > 16 * 1024
    # The record stores a bounded description, not the oversized tree itself.
    assert _serialized_bytes(record.raw_payload) <= 16 * 1024


def test_menu_item_payload_is_bounded_but_keeps_error_codes() -> None:
    sink = RecordingDeadLetterSink()
    adapter = MenuJSONAdapter(
        {
            "categories": [
                {
                    "name": "Specials",
                    "items": [
                        {
                            "id": "oversized",
                            "name": "Broken",
                            "price": "10.00",
                            "blob": "z" * 200_000,
                            # Invalid price keeps this row a validation failure.
                            "variants": [{"id": "v1", "price": "not-a-price"}],
                        }
                    ],
                }
            ]
        },
        store="restaurant-a",
        sync_run_id=uuid4(),
        dead_letter_sink=sink,
        max_record_bytes=4096,
    )

    list(adapter.fetch_stream())

    assert sink.records, "the invalid variant must still be dead-lettered"
    assert all(_serialized_bytes(record.raw_payload) <= 4096 for record in sink.records)
    assert "decimal_parsing" in {record.error_code for record in sink.records}
