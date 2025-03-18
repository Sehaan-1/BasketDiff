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
