"""Typer operator commands for sync lifecycle and on-call inspection."""

import json
import logging
import sys
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import Annotated, Any
from uuid import UUID

import psycopg
import typer
from psycopg import Connection
from pydantic import ValidationError

from basketdiff.adapters.base import AdapterFeedError
from basketdiff.adapters.csv import SupermarketCSVAdapter
from basketdiff.db.connection import connect_database
from basketdiff.db.dlq_correction import (
    list_dead_letters,
    load_corrections_file,
    plan_corrected_replay,
    replay_corrected_dead_letters,
)
from basketdiff.db.migrations import apply_migrations
from basketdiff.db.queries import (
    DEFAULT_FRESHNESS_SLA_SECONDS,
    get_freshness_report,
    get_schema_change_report,
)
from basketdiff.db.replay import replay_dead_letters
from basketdiff.db.repository import CatalogRepository, IngestionResult
from basketdiff.db.schema_gaps import find_schema_gaps
from basketdiff.feed_validation import DEFAULT_MAX_SAMPLES, MAX_SAMPLES, validate_csv_feed
from basketdiff.resolution.resolver import EntityResolver
from basketdiff.schema_report import render_schema_change_report_markdown
from basketdiff.schemas.models import (
    NormalizedQuantity,
    RawPartnerItem,
    SchemaGapObservation,
    StoreOffer,
)
from basketdiff.units import QuantityParseError, normalize_quantity

app = typer.Typer(no_args_is_help=True, help="BasketDiff catalog and on-call operations")
logger = logging.getLogger(__name__)


def _report_error(error: Exception) -> None:
    typer.echo(f"basketdiff: {error}", err=True)
    raise typer.Exit(code=2)


@app.command()
def approve(
    run_id: Annotated[UUID, typer.Option("--run-id", help="Quarantined sync run UUID")],
) -> None:
    """Apply a quarantined full-store snapshot after operator review."""
    try:
        with connect_database() as connection:
            apply_migrations(connection)
            result = CatalogRepository(connection).approve_quarantined_run(run_id)
    except (ValueError, psycopg.Error) as error:
        _report_error(error)
    typer.echo(
        f"Approved run {run_id}: {result.new_offers} new, {result.changed_offers} changed, "
        f"{result.unchanged_offers} unchanged, {result.vanished_offers} vanished."
    )


def ingest_csv_snapshot(
    connection: Connection[tuple[Any, ...]], store: str, csv_path: Path
) -> tuple[UUID, IngestionResult]:
    """Run the CSV adapter, entity resolver, and atomic repository write on one connection.

    Rows are validated while streaming so malformed rows can be dead-lettered independently,
    then resolution and snapshot ingestion share one transaction: CREATE_NEW products are
    staged for the run and promoted into the canonical catalog only when this snapshot is
    applied or, after quarantine, explicitly approved.
    """
    repository = CatalogRepository(connection)
    run_id = repository.create_sync_run(store)
    try:
        adapter = SupermarketCSVAdapter(
            csv_path,
            store=store,
            sync_run_id=run_id,
            dead_letter_sink=repository,
        )
        parsed: list[tuple[RawPartnerItem, Decimal, NormalizedQuantity | None]] = []
        schema_gaps: list[SchemaGapObservation] = []
        for raw in adapter.fetch_stream():
            item = RawPartnerItem.model_validate(raw.model_dump())
            schema_gaps.extend(
                find_schema_gaps(
                    item.store,
                    item.attributes,
                    {"brand", "brands", "brands_tags", "allergens_tags", "labels_tags"},
                )
            )
            if item.price is None:
                raise ValueError(f"CSV item {item.sku!r} has no price")
            try:
                quantity = normalize_quantity(item.quantity_text) if item.quantity_text else None
            except QuantityParseError as error:
                raise ValueError(f"invalid quantity for SKU {item.sku!r}: {error}") from error
            parsed.append((item, item.price, quantity))
        with connection.transaction():
            resolver = EntityResolver(connection, staging_run_id=run_id)
            offers: list[StoreOffer] = []
            for item, price, quantity in parsed:
                decision = resolver.resolve_in_transaction(item)
                offers.append(
                    StoreOffer(
                        store=item.store,
                        sku=item.sku,
                        product_id=decision.product_id,
                        title=item.title,
                        price=price,
                        quantity=quantity,
                        source_updated_at=item.source_updated_at,
                    )
                )
            result = repository.ingest_batch(
                run_id, offers, schema_gaps, _allow_ambient_transaction=True
            )
    except Exception as error:
        try:
            repository.fail_sync_run(run_id, error)
        except Exception:
            logger.exception("Could not mark CSV sync failed", extra={"sync_run_id": str(run_id)})
        raise
    return run_id, result


@app.command()
def sync(
    store: Annotated[str, typer.Option("--store", help="Source store identifier")],
    csv_path: Annotated[Path, typer.Option("--csv", exists=True, dir_okay=False)],
) -> None:
    """Ingest a complete retailer CSV snapshot."""
    try:
        with connect_database() as connection:
            apply_migrations(connection)
            run_id, result = ingest_csv_snapshot(connection, store, csv_path)
    except (AdapterFeedError, OSError, ValueError, ValidationError, psycopg.Error) as error:
        _report_error(error)
    typer.echo(
        f"Sync {run_id}: {result.new_offers} new, {result.changed_offers} changed, "
        f"{result.unchanged_offers} unchanged, {result.vanished_offers} vanished; "
        f"{result.schema_gaps_recorded} schema gaps."
    )
    if result.quarantined:
        typer.echo("Quarantined: " + ", ".join(result.quarantine_reasons), err=True)
        raise typer.Exit(code=3)


@app.command("validate-feed")
def validate_feed(
    store: Annotated[str, typer.Option("--store", help="Source store identifier")],
    csv_path: Annotated[Path, typer.Option("--csv", exists=True, dir_okay=False)],
    max_samples: Annotated[
        int,
        typer.Option(
            "--max-samples",
            min=0,
            max=MAX_SAMPLES,
            help="Rejected rows to include in the report",
        ),
    ] = DEFAULT_MAX_SAMPLES,
) -> None:
    """Check a retailer CSV feed without changing the catalog.

    Streams the feed through the same row contracts as ``sync`` and reports
    valid/rejected rows, missing required fields, absent required columns,
    and a bounded sample of errors as JSON. No database is contacted, so a
    bad partner feed can be rejected before it reaches production. Exits 1
    when the feed is not clean.
    """
    try:
        report = validate_csv_feed(store, csv_path, max_samples=max_samples)
    except (OSError, ValueError) as error:
        _report_error(error)
    typer.echo(json.dumps(report.model_dump(mode="json"), indent=2, sort_keys=True))
    if not report.valid:
        raise typer.Exit(code=1)


@app.command("replay-dlq")
def replay_dlq(
    run_id: Annotated[UUID, typer.Option("--run-id", help="Original sync run UUID")],
) -> None:
    """Replay corrected pending dead letters from a previous sync run."""
    try:
        with connect_database() as connection:
            apply_migrations(connection)
            replay_id, result = replay_dead_letters(connection, run_id)
    except (ValueError, psycopg.Error, ValidationError) as error:
        _report_error(error)
    typer.echo(
        f"Replay {replay_id}: {result.new_offers} new, {result.changed_offers} changed, "
        f"{result.unchanged_offers} unchanged."
    )


@app.command("dlq-inspect")
def dlq_inspect(
    run_id: Annotated[UUID, typer.Option("--run-id", help="Original sync run UUID")],
    limit: Annotated[
        int, typer.Option("--limit", min=1, max=1000, help="Max records to print")
    ] = 100,
    include_replayed: Annotated[
        bool, typer.Option("--include-replayed", help="Also show already-replayed rows")
    ] = False,
) -> None:
    """Print rejected records for a run as JSON, ready to edit into a corrections file.

    Pending rows only by default. Edit a row's ``raw_payload``, save the output to
    a file, and pass it to ``dlq-replay-corrected`` -- no manual database edits.
    """
    try:
        with connect_database() as connection:
            apply_migrations(connection)
            records = list_dead_letters(
                connection, run_id, pending_only=not include_replayed, limit=limit
            )
    except (ValueError, psycopg.Error) as error:
        _report_error(error)
    typer.echo(
        json.dumps(
            [record.model_dump(mode="json") for record in records],
            indent=2,
            sort_keys=True,
        )
    )


@app.command("dlq-replay-corrected")
def dlq_replay_corrected(
    run_id: Annotated[UUID, typer.Option("--run-id", help="Original sync run UUID")],
    corrections_path: Annotated[
        Path,
        typer.Option(
            "--corrections",
            exists=True,
            dir_okay=False,
            help="JSON/JSONL file of corrected payloads keyed by DLQ id",
        ),
    ],
    corrected_by: Annotated[
        str, typer.Option("--corrected-by", help="Operator recording the correction")
    ],
    reason: Annotated[str, typer.Option("--reason", help="Why the partner payload was wrong")],
    dry_run: Annotated[
        bool,
        typer.Option("--dry-run", help="Validate the file and rows; write nothing"),
    ] = False,
) -> None:
    """Replay corrected DLQ payloads from a file, leaving uncorrected rows pending.

    The corrected payload, operator, reason, and file hash are stored on each DLQ
    row in the replay transaction; the original payload is preserved. ``--dry-run``
    validates the whole file first and reports what would be replayed.
    """
    try:
        corrections, sha256 = load_corrections_file(corrections_path)
        with connect_database() as connection:
            apply_migrations(connection)
            if dry_run:
                plan = plan_corrected_replay(connection, run_id, corrections)
                typer.echo(
                    json.dumps(
                        {
                            "dry_run": True,
                            "source_run_id": str(run_id),
                            "corrections_file_sha256": sha256,
                            "would_replay": [
                                {"dlq_id": dlq_id, "sku": item.sku}
                                for dlq_id, item, _ in plan.items
                            ],
                            "pending_remaining": plan.pending_remaining,
                        },
                        indent=2,
                        sort_keys=True,
                    )
                )
                return
            replay_id, result, plan = replay_corrected_dead_letters(
                connection,
                run_id,
                corrections,
                corrected_by=corrected_by,
                correction_reason=reason,
                corrections_sha256=sha256,
            )
    except (OSError, ValueError, psycopg.Error, ValidationError) as error:
        _report_error(error)
    typer.echo(
        f"Replay {replay_id}: {result.new_offers} new, {result.changed_offers} changed, "
        f"{result.unchanged_offers} unchanged; corrected {len(plan.items)} DLQ record(s), "
        f"{plan.pending_remaining} still pending."
    )


@app.command("freshness-check")
def freshness_check(
    sla_seconds: Annotated[int, typer.Option(min=1)] = DEFAULT_FRESHNESS_SLA_SECONDS,
) -> None:
    """Report per-store freshness and the latest run's integration scorecard."""
    try:
        with connect_database() as connection:
            apply_migrations(connection)
            report = get_freshness_report(connection, sla_seconds=sla_seconds)
    except (ValueError, psycopg.Error) as error:
        _report_error(error)
    typer.echo(json.dumps(report.model_dump(mode="json"), indent=2, sort_keys=True))
    if not report.healthy:
        raise typer.Exit(code=1)


@app.command("schema-report")
def schema_report(
    store: Annotated[str | None, typer.Option("--store", help="Only this partner/store")] = None,
    since: Annotated[
        str | None,
        typer.Option("--since", help="ISO 8601 datetime; only fields first seen at/after it"),
    ] = None,
    limit: Annotated[int, typer.Option("--limit", min=1, max=500)] = 100,
    output_format: Annotated[str, typer.Option("--format", help="'json' or 'markdown'")] = "json",
) -> None:
    """Report newly seen partner fields with inferred types and examples, by store."""
    if output_format not in ("json", "markdown"):
        _report_error(ValueError("--format must be 'json' or 'markdown'"))
    since_dt: datetime | None = None
    if since is not None:
        try:
            since_dt = datetime.fromisoformat(since.replace("Z", "+00:00"))
        except ValueError:
            _report_error(ValueError(f"--since must be an ISO 8601 datetime, got {since!r}"))
    try:
        with connect_database() as connection:
            apply_migrations(connection)
            report = get_schema_change_report(connection, store=store, since=since_dt, limit=limit)
    except (ValueError, psycopg.Error) as error:
        _report_error(error)
    if output_format == "markdown":
        typer.echo(render_schema_change_report_markdown(report), nl=False)
    else:
        typer.echo(json.dumps(report.model_dump(mode="json"), indent=2, sort_keys=True))


def main(argv: list[str] | None = None) -> int:
    """Run the requested operator command."""
    app(args=argv)
    return 0


if __name__ == "__main__":
    sys.exit(main())
