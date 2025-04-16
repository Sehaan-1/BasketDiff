"""Concise Markdown rendering of a partner schema-change report."""

import json

from basketdiff.db.read_models import PartnerSchemaChangeReport

_MAX_EXAMPLE_CHARS = 120


def _example(sample_value: object) -> str:
    try:
        rendered = json.dumps(sample_value, ensure_ascii=False, sort_keys=True, default=str)
    except (TypeError, ValueError):
        rendered = str(sample_value)
    rendered = rendered.replace("|", "\\|").replace("\n", " ").replace("\r", " ")
    if len(rendered) > _MAX_EXAMPLE_CHARS:
        rendered = rendered[: _MAX_EXAMPLE_CHARS - 1] + "…"
    return rendered


def render_schema_change_report_markdown(report: PartnerSchemaChangeReport) -> str:
    """Render newly seen fields, inferred types, and examples grouped by store."""
    shown = sum(partner.field_count for partner in report.partners)
    lines = [
        "# Partner schema-change report",
        "",
        f"Generated: {report.generated_at.isoformat()} | Stores: {report.total_stores} | "
        f"New fields: {report.total_fields} (showing {shown}) | "
        f"Observations: {report.total_seen_count}",
    ]
    if report.since is not None:
        lines.append(f"Since (first seen): {report.since.isoformat()}")
    if report.truncated:
        lines.append(
            "Truncated: more fields match than are shown; raise --limit for the full list."
        )
    if not report.partners:
        lines.extend(["", "No schema gaps recorded."])
        return "\n".join(lines) + "\n"
    for partner in report.partners:
        lines.extend(
            [
                "",
                f"## {partner.store} ({partner.field_count} field(s), "
                f"{partner.total_seen_count} observation(s))",
                "",
                "| Field | Type | Example | Seen | First seen | Last seen |",
                "| --- | --- | --- | ---: | --- | --- |",
            ]
        )
        for field in partner.fields:
            lines.append(
                f"| {field.field_path} | {field.inferred_type} | {_example(field.sample_value)} "
                f"| {field.seen_count} | {field.first_seen_at.isoformat()} "
                f"| {field.last_seen_at.isoformat()} |"
            )
    return "\n".join(lines) + "\n"
