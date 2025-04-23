import re
from datetime import UTC, datetime

import pytest

from basketdiff.cli import main
from basketdiff.db.read_models import (
    PartnerSchemaChangeReport,
    PartnerSchemaChanges,
    SchemaChangeField,
)
from basketdiff.schema_report import render_schema_change_report_markdown

_ANSI_ESCAPE = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")

AT = datetime(2026, 2, 1, 9, 0, tzinfo=UTC)


def _report() -> PartnerSchemaChangeReport:
    return PartnerSchemaChangeReport(
        generated_at=AT,
        since=AT,
        total_fields=2,
        total_stores=1,
        total_seen_count=7,
        truncated=False,
        partners=(
            PartnerSchemaChanges(
                store="store-a",
                field_count=2,
                total_seen_count=7,
                fields=(
                    SchemaChangeField(
                        store="store-a",
                        field_path="attributes.loyalty_price",
                        inferred_type="number",
                        sample_value=1.25,
                        seen_count=5,
                        first_seen_at=AT,
                        last_seen_at=AT,
                    ),
                    SchemaChangeField(
                        store="store-a",
                        field_path="attributes.notes",
                        inferred_type="string",
                        sample_value="a|b\nc",
                        seen_count=2,
                        first_seen_at=AT,
                        last_seen_at=AT,
                    ),
                ),
            ),
        ),
    )


def test_markdown_report_groups_by_store_with_type_and_example() -> None:
    text = render_schema_change_report_markdown(_report())

    assert "# Partner schema-change report" in text
    assert "Stores: 1" in text
    assert "New fields: 2 (showing 2)" in text
    assert "Observations: 7" in text
    assert "## store-a (2 field(s), 7 observation(s))" in text
    assert "| attributes.loyalty_price | number | 1.25 | 5 |" in text
    # Pipe in a sample must not break the table; JSON escapes the newline.
    assert "a\\|b\\nc" in text


def test_markdown_report_handles_empty_and_truncation() -> None:
    empty = PartnerSchemaChangeReport(generated_at=AT, truncated=True, total_fields=9)

    text = render_schema_change_report_markdown(empty)

    assert "No schema gaps recorded." in text
    assert "Truncated:" in text


def test_schema_report_command_rejects_bad_format(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as error:
        main(["schema-report", "--format", "yaml"])
    assert error.value.code == 2
    assert "--format must be 'json' or 'markdown'" in capsys.readouterr().err


def test_schema_report_command_rejects_bad_since() -> None:
    with pytest.raises(SystemExit) as error:
        main(["schema-report", "--since", "yesterday"])
    assert error.value.code == 2


def test_schema_report_help_is_available(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as error:
        main(["schema-report", "--help"])
    assert error.value.code == 0
    help_text = _ANSI_ESCAPE.sub("", capsys.readouterr().out)
    assert "--since" in help_text
