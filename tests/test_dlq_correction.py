"""Unit tests for DLQ correction parsing and the inspect/corrected-replay commands."""

import re
from hashlib import sha256
from pathlib import Path

import pytest

from basketdiff.cli import main
from basketdiff.db.dlq_correction import load_corrections_file, parse_corrections

_ANSI_ESCAPE = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")

_PAYLOAD = {"sku": "sku-1", "title": "Milk", "price": "2.50"}


def test_parse_jsonl_corrections() -> None:
    text = '{"dlq_id": 7, "payload": {"sku": "sku-1", "title": "Milk", "price": "2.50"}}\n'
    assert parse_corrections(text) == {7: _PAYLOAD}


def test_parse_inspection_output_shape() -> None:
    # The dlq-inspect JSON array, with raw_payload edited, feeds back unchanged.
    text = (
        '[{"id": 3, "sync_run_id": "x", "sku": "sku-1", "error_code": "missing", '
        '"raw_payload": {"sku": "sku-1", "title": "Milk", "price": "2.50"}}]'
    )
    assert parse_corrections(text) == {3: _PAYLOAD}


def test_parse_wrapped_and_flat_corrections() -> None:
    assert parse_corrections(
        '{"corrections": [{"dlq_id": 1, "raw_payload": '
        '{"sku": "a", "title": "A", "price": "1.00"}}]}'
    ) == {1: {"sku": "a", "title": "A", "price": "1.00"}}
    assert parse_corrections('[{"dlq_id": 2, "sku": "b", "title": "B", "price": "1.00"}]') == {
        2: {"sku": "b", "title": "B", "price": "1.00"}
    }


def test_parse_rejects_duplicates_bad_ids_and_truncated_payloads() -> None:
    with pytest.raises(ValueError, match="duplicate dlq_id 1"):
        parse_corrections(
            '[{"dlq_id": 1, "payload": {"sku": "a"}}, {"dlq_id": 1, "payload": {"sku": "b"}}]'
        )
    with pytest.raises(ValueError, match="positive integer"):
        parse_corrections('[{"dlq_id": true, "payload": {"sku": "a"}}]')
    with pytest.raises(ValueError, match="truncated"):
        parse_corrections(
            '[{"dlq_id": 1, "payload": {"sku": "a", "_basketdiff_truncated": {"reason": "x"}}}]'
        )
    with pytest.raises(ValueError, match="invalid JSON"):
        parse_corrections('{"dlq_id": 1\nnot json\n')
    with pytest.raises(ValueError, match="no entries|empty"):
        parse_corrections("[]")


def test_load_corrections_file_hashes_the_file(tmp_path: Path) -> None:
    path = tmp_path / "corrections.jsonl"
    text = '{"dlq_id": 7, "payload": {"sku": "sku-1", "title": "Milk", "price": "2.50"}}\n'
    path.write_bytes(text.encode("utf-8"))
    corrections, digest = load_corrections_file(path)
    assert corrections == {7: _PAYLOAD}
    assert digest == sha256(text.encode("utf-8")).hexdigest()


def test_dlq_correction_command_help_is_available(capsys: pytest.CaptureFixture[str]) -> None:
    for command, option in (
        ("dlq-inspect", "--run-id"),
        ("dlq-replay-corrected", "--corrections"),
    ):
        with pytest.raises(SystemExit) as error:
            main([command, "--help"])
        assert error.value.code == 0
        help_text = _ANSI_ESCAPE.sub("", capsys.readouterr().out)
        assert option in help_text
    with pytest.raises(SystemExit) as error:
        main(["dlq-replay-corrected", "--run-id", "not-a-uuid"])
    assert error.value.code == 2
