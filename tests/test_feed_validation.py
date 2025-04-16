import json

import pytest

from basketdiff.cli import main
from basketdiff.feed_validation import validate_csv_feed

CLEAN_FEED = """\
sku,title,price,quantity_text,gtin,source_updated_at
milk-500,Amul Taaza Toned Milk 500 ml,32.00,500 ml,,
biscuits-200,Britannia Good Day Butter Cookies 200 g,25.00,200 g,,
"""

DIRTY_FEED = """\
sku,title,price,quantity_text,gtin
sku-ok,Milk,40.00,500 g,4006381333931
sku-no-price,Missing price,,250 g,
sku-no-title,,10.00,100 g,
sku-bad-price,Bad price,not-a-price,1 kg,
sku-bad-gtin,Bad GTIN,10.00,100 g,4006381333932
sku-bad-qty,Bad quantity,10.00,about a handful,
sku-ok,Duplicate SKU,41.00,500 g,4006381333931
"""


def _write(tmp_path, content: str, name: str = "feed.csv"):
    path = tmp_path / name
    path.write_text(content, encoding="utf-8")
    return path


def test_clean_feed_is_fully_valid(tmp_path) -> None:
    report = validate_csv_feed("demo-store", _write(tmp_path, CLEAN_FEED))

    assert report.valid
    assert report.total_rows == report.valid_rows == 2
    assert report.rejected_rows == 0
    assert report.missing_fields == {}
    assert report.missing_headers == []
    assert report.sample_errors == []
    assert report.fatal_error is None


def test_dirty_feed_reports_rejected_rows_missing_fields_and_samples(tmp_path) -> None:
    report = validate_csv_feed("demo-store", _write(tmp_path, DIRTY_FEED))

    assert not report.valid
    assert report.total_rows == 7
    assert report.valid_rows == 1
    assert report.rejected_rows == 6
    assert report.missing_fields == {"price": 1, "title": 1}
    sampled_skus = {sample.sku for sample in report.sample_errors}
    assert "sku-no-price" in sampled_skus
    price_sample = next(s for s in report.sample_errors if s.sku == "sku-no-price")
    assert price_sample.line == 3
    assert "price" in price_sample.fields
    duplicate = [s for s in report.sample_errors if "sku" in s.fields]
    assert duplicate and "duplicate" in duplicate[0].error
    quantity = [s for s in report.sample_errors if "quantity_text" in s.fields]
    assert quantity and quantity[0].sku == "sku-bad-qty"


def test_sample_errors_are_bounded(tmp_path) -> None:
    report = validate_csv_feed("demo-store", _write(tmp_path, DIRTY_FEED), max_samples=2)

    assert report.rejected_rows == 6
    assert len(report.sample_errors) == 2
    zero = validate_csv_feed("demo-store", _write(tmp_path, DIRTY_FEED), max_samples=0)
    assert zero.rejected_rows == 6
    assert zero.sample_errors == []


def test_missing_required_header_uses_missing_fields(tmp_path) -> None:
    feed = "sku,title,quantity_text\nsku-1,Milk,500 g\nsku-2,Bread,400 g\n"
    report = validate_csv_feed("demo-store", _write(tmp_path, feed))

    assert not report.valid
    assert report.missing_headers == ["price"]
    assert report.missing_fields == {"price": 2}
    assert report.valid_rows == 0
    assert report.rejected_rows == 2


def test_empty_feed_reports_fatal_error(tmp_path) -> None:
    report = validate_csv_feed("demo-store", _write(tmp_path, ""))

    assert not report.valid
    assert report.fatal_error == "CSV feed is empty"
    assert report.total_rows == 0


def test_blank_lines_are_skipped_like_sync(tmp_path) -> None:
    feed = CLEAN_FEED + "\n,,,\n"
    report = validate_csv_feed("demo-store", _write(tmp_path, feed))

    assert report.valid
    assert report.total_rows == 2


def test_validate_feed_does_not_change_the_input_file(tmp_path) -> None:
    path = _write(tmp_path, DIRTY_FEED)
    before = path.read_bytes()

    validate_csv_feed("demo-store", path)

    assert path.read_bytes() == before


def test_validate_feed_cli_reports_json_and_needs_no_database(
    tmp_path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("DATABASE_URL", raising=False)
    path = _write(tmp_path, DIRTY_FEED)

    with pytest.raises(SystemExit) as error:
        main(["validate-feed", "--store", "demo-store", "--csv", str(path)])

    assert error.value.code == 1
    payload = json.loads(capsys.readouterr().out)
    assert payload["store"] == "demo-store"
    assert payload["valid_rows"] == 1
    assert payload["rejected_rows"] == 6
    assert payload["missing_fields"] == {"price": 1, "title": 1}
    assert payload["valid"] is False
    assert len(payload["sample_errors"]) <= 10


def test_validate_feed_cli_clean_feed_exits_zero(
    tmp_path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = _write(tmp_path, CLEAN_FEED)

    with pytest.raises(SystemExit) as error:
        main(["validate-feed", "--store", "demo-store", "--csv", str(path)])
    assert error.value.code == 0

    payload = json.loads(capsys.readouterr().out)
    assert payload["valid"] is True
    assert payload["valid_rows"] == 2
