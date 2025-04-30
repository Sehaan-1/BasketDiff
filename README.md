# BasketDiff

BasketDiff is a grocery catalog normalization and comparison project. It provides validated
catalog contracts, quantity normalization, transactional PostgreSQL offer history, partner-feed
adapters, hybrid entity resolution, bad-feed protection, offer analytics, operational APIs, and
an on-call CLI.

## Walkthrough

A short end-to-end tour of the catalog pipeline — feed validation, normalization,
entity resolution, snapshot safety, and the operator/API surface
(103 seconds, 3.9 MB):

<video controls preload="metadata" width="720" poster="docs/assets/basketdiff-walkthrough-poster.jpg">
  <source src="docs/assets/basketdiff-walkthrough.mp4" type="video/mp4">
  <a href="docs/assets/basketdiff-walkthrough.mp4">Watch the BasketDiff walkthrough (MP4)</a>
</video>

[![BasketDiff walkthrough](docs/assets/basketdiff-walkthrough-poster.jpg)](docs/assets/basketdiff-walkthrough.mp4)

If the player above does not load in your renderer, open the
[walkthrough video](docs/assets/basketdiff-walkthrough.mp4) directly
(H.264/AAC MP4, faststart).

## Architecture

```mermaid
flowchart LR
    CSV[Retailer CSV] --> AD[Streaming adapters]
    OFF[Open Food Facts] --> AD
    MENU[Restaurant menu JSON] --> AD
    AD --> VAL[Pydantic validation]
    VAL -->|valid items| RES[Entity resolver]
    VAL -->|invalid payloads| DLQ[(Dead-letter queue)]
    RES --> SNAP[Snapshot staging + circuit breaker]
    SNAP -->|clean/approved| SCD[(PostgreSQL SCD2 offers)]
    SNAP --> GAPS[(Schema-gap observations)]
    SCD --> ANA[Analytics and read queries]
    GAPS --> ANA
    DLQ -->|correct + replay| SNAP
    ANA --> API[FastAPI]
    ANA --> CLI[Typer on-call CLI]
```

The repository layer owns atomic snapshot application and migration management. Invalid input
is retained in the DLQ; truncated or anomalous full snapshots are quarantined before live offers
change. DLQ replay is a partial `DLQ_REPLAY` run, not a full-store snapshot, so it cannot expire
unrelated SKUs.

## One-command local demo

Requires Docker Compose. From the repository root:

```sh
docker compose up --build
```

This starts PostgreSQL 16, loads a three-item demo CSV snapshot, and starts the API on port
8000. Open <http://localhost:8000/docs> for the interactive API. The demo CLI sync applies the
migrations and populates the sample catalog before Uvicorn starts. To stop the stack, press
Ctrl-C; add `-d` to run it detached.

## Development and validation

Requires Python 3.11+ and PostgreSQL 16 for database integration tests. Dependency resolution is
pinned in `uv.lock`; CI installs from it with `uv sync --frozen`, so the verified versions are
exact rather than whatever latest satisfies the ranges in `pyproject.toml`.

```sh
uv sync --frozen --extra dev
uv run ruff check .
uv run ruff format --check .
uv run mypy --strict src/basketdiff
uv run pytest
```

Plain `pip` works too, but install the exported lock instead of resolving freely:

```sh
python -m pip install --require-hashes -r requirements-dev.lock
python -m pip install --no-deps --no-build-isolation -e .
```

Start the local database before running the PostgreSQL integration tests:

```sh
docker compose up -d postgres
export DATABASE_URL='postgresql://basketdiff:basketdiff-local@localhost:5432/basketdiff'
uv run pytest
```

Integration tests skip when `DATABASE_URL` is not set. CI provisions PostgreSQL 16 and runs
them against a real server. The repository uses versioned SQL migrations, checks migration
checksums, and requires idle connections for repository operations.

### Offline installs

Nothing is fetched at runtime, so an air-gapped machine can build and test from a prepared
wheelhouse. On a connected machine that is already synced:

```sh
python -m pip download -r requirements-dev.lock -d wheelhouse
python -m pip download -r requirements-build.lock -d wheelhouse
```

Copy `wheelhouse/` to the offline machine, then:

```sh
python -m venv .venv
.venv/bin/pip install --no-index --find-links wheelhouse -r requirements-dev.lock
.venv/bin/pip install --no-index --find-links wheelhouse --no-build-isolation --no-deps -e .
.venv/bin/pytest
```

The Docker image follows the same idea: it installs `requirements.lock` and
`requirements-build.lock` with hash checking before building the project, so a warm image cache
makes `docker compose up` offline-safe.

Integration tests skip when `DATABASE_URL` is not set. CI provisions PostgreSQL 16 and runs
them against a real server. The repository uses versioned SQL migrations, checks migration
checksums, and requires idle connections for repository operations.

## Feed adapters and data contracts

`BaseStoreAdapter.fetch_stream()` yields validated `RawPartnerItem` records. The Open Food
Facts adapter pages with bounded HTTPX timeouts and retries; the supermarket CSV adapter
streams records without loading the file into memory; and the menu JSON adapter walks nested
category trees and emits explicit sellable variants. GTIN values are checksum validated.
Malformed records go through a required `DeadLetterSink`; its batches preserve Pydantic error
codes and are bounded by both record count and serialized bytes, with a per-record payload
ceiling, so a few oversized rejected rows cannot consume unbounded memory or force huge
database writes. A payload over budget keeps its diagnostic keys and records a
`_basketdiff_truncated` marker with the omitted byte count. CSV rows above `max_row_bytes`
become one `csv_record_too_large` record carrying a bounded raw-line excerpt, and menu
documents above `max_document_bytes` are rejected before they are materialized. If the sink
cannot persist a batch, the adapter fails visibly rather than silently dropping rejected rows. Menu modifier options and availability windows remain
flattened attributes to avoid inventing SKU combinations.

The quantity parser supports mass (`mg`, `g`, `kg`), volume (`ml`, `l`), and item counts
(`pc`, `pcs`, `piece`, `pieces`, `count`, `ct`), including multipacks such as `2 x 250 ml`.
Unknown or malformed units are rejected rather than guessed. Offer history is keyed by
`(store, sku)`; a stable content fingerprint of price, total base quantity/unit, stock status,
and title prevents unchanged offers from generating new SCD2 versions. Older
`source_updated_at` values cannot replace a newer current offer. Unmapped partner JSON paths
can be recorded with inferred types and bounded sample values.

## Resolution and feed safety

`EntityResolver` provides exact GTIN resolution, bounded PostgreSQL trigram candidate retrieval,
explainable title/brand/size scoring, a strict unit-family guard, and transactional manual SKU
overrides. Clear candidates at or above 0.85 can auto-link; scores from 0.60 inclusive to below
0.85 and near-ties require review; lower scores create a canonical product. Malformed non-empty
quantity text always requires review unless an explicit override or exact GTIN already resolves
the item. Use `EntityResolver.set_override(store, sku, product_id, reason)` to persist a
human-reviewed mapping; a target product must already exist. Review decisions themselves are
returned to the caller and are not persisted as a queue in the current implementation.

Full-store snapshot processing treats each completed sync run as a full store snapshot. Before
modifying current offers, the repository computes vanished-SKU, zero-price, and greater-than-3x
price-spike percentages.
Defaults quarantine at 20%, 5%, and 1%, respectively. Quarantined runs preserve the exact staged
snapshot without changing live offers; review and explicitly approve one with:

```sh
basketdiff approve --run-id <sync-run-uuid>
```

Approval applies the snapshot atomically and closes previously current SKUs that are absent. New
canonical products discovered while resolving a snapshot are staged for that run and become
canonical only when its offers are applied or approved, so failed or unapproved feeds cannot
influence future matching. A pending quarantine blocks later sync runs for that store. Snapshots
for one store apply in
start order: an older run that reaches application after a newer snapshot has completed is
refused with `StaleSyncRunError` and recorded as `SUPERSEDED` instead of overwriting newer
offers, so overlapping feeds cannot run last-writer-wins. `DLQ_REPLAY` runs are partial and
exempt from that fence. SCD2 shrinkflation analysis reports
the exact Decimal effective unit-price hike for pack-size decreases at flat or higher prices.
`rank_substitutes` returns current in-stock offers from the same store/category/unit family,
ordered by price per 100 base units; supplied allergen and dietary-tag exclusions are deny-lists
and fail closed when corresponding candidate metadata is incomplete.

## API and operator CLI

Run `uvicorn basketdiff.api:app --host 0.0.0.0 --port 8000` to serve the API. Pending database
migrations are applied once during application startup, not on each request. `MIGRATOR_DATABASE_URL`
can provide a migration-capable connection; it defaults to `DATABASE_URL` for local development
and the demo. In production, use a privileged `MIGRATOR_DATABASE_URL` and a least-privilege,
read-only `DATABASE_URL` for API requests. Request connections also set PostgreSQL's
`default_transaction_read_only` session default.

Read endpoints are:

- `GET /products/{id}/history` — bounded SCD2 history for a canonical product.
- `GET /products/{id}/offers` — current cross-store offers for a canonical product, ranked by
  price per 100 g/ml/count.
- `GET /alerts/shrinkflation` — paginated shrinkflation transitions, optionally filtered by store.
- `GET /alerts/price-changes` — recent SCD2 price increases and drops, most recent first,
  optionally filtered by store, direction (`increase`/`decrease`), and age in days.
- `GET /substitutes/{sku}?store=...` — ranked same-store alternatives with optional allergen and
dietary-tag deny-lists.
- `GET /schema-gaps` — paginated unmapped-field observations.
- `GET /schema-gaps/report` — concise partner schema-change report: newly seen fields
  (optionally only those first seen at/after `since`) grouped by store, each with its inferred
  type, a sample value, and seen/first-seen/last-seen timestamps; totals cover all matching
  fields even when `limit` truncates the listing.
- `GET /health/freshness?sla_seconds=...` — per-store clean-snapshot timestamp, age, stale flag,
and aggregate health, plus a per-store integration scorecard for the latest run (by run order):
run id/status, accepted count (the run's staged offers from `quality_metrics.incoming_sku_count`,
falling back to applied new+changed+unchanged), rejected count (that run's DLQ rows), last
quarantine reason(s), and schema-gap count. Stores without a clean sync are stale.

The Typer commands are `basketdiff sync --store <store> --csv <path>`,
`basketdiff approve --run-id <uuid>`, `basketdiff replay-dlq --run-id <uuid>`,
`basketdiff dlq-inspect --run-id <uuid>`,
`basketdiff dlq-replay-corrected --run-id <uuid> --corrections <file> --corrected-by <operator> --reason <text> [--dry-run]`, and
`basketdiff freshness-check --sla-seconds <seconds>`, and
`basketdiff schema-report [--store <store>] [--since <_iso8601>] [--limit <n>] [--format json|markdown]`
(newly seen partner fields by store, with inferred types and examples). Replay reads pending DLQ payloads in stable

Before syncing a partner feed, preflight it with
`basketdiff validate-feed --store <store> --csv <path> [--max-samples <n>]`. This streams the CSV
through the same row contracts as `sync` (required sku/title/price, GTIN checksum, quantity
parsing, duplicate SKUs) but never contacts the database or changes the catalog. It prints a JSON
report with valid and rejected row counts, per-field missing-field counts, any required columns
absent from the header, and a bounded sample of rejected rows; it exits 1 when the feed is not
clean, so a bad feed can be rejected in CI or by an operator before it reaches production.
ID order; after repairing a payload, rerunning the command creates a linked replay run and marks
only successfully replayed DLQ rows complete.

To repair a rejected partner payload without editing the database by hand, inspect the run's
pending DLQ rows as JSON (`basketdiff dlq-inspect --run-id <uuid>`), edit each row's
`raw_payload`, and save the output (or JSONL entries of
`{"dlq_id": <id>, "payload": {...}}`) to a corrections file. Preview with
`basketdiff dlq-replay-corrected --run-id <uuid> --corrections <file> --corrected-by <operator> --reason <text> --dry-run`,
then drop `--dry-run` to replay. Every correction is validated against the pending rows before
anything is written — unknown, already-replayed, duplicate, wrong-store, or truncated payloads
abort the whole file — and only the corrected subset is replayed, leaving the rest pending. The
original `raw_payload` is never overwritten: the corrected payload, operator, reason, corrections
file SHA-256, and timestamp are stored on the DLQ row in the same transaction as the replay run,
which is linked back through `replay_run_id`.

## Measured results (local reference run)

These are local reference measurements, not performance or quality claims about a production
PostgreSQL deployment:

- **10,000-row CSV adapter microbenchmark:** 0.141 seconds, about **71,133 validated rows/second**.
  This only measures CSV streaming and Pydantic validation; it is not ingestion throughput. Re-run
  with `PYTHONPATH=src python scripts/benchmark_10k_csv.py`.
- **10,000-row DB-backed sync:** **102.7 seconds**, about **97 rows/second**, and **82.1 MiB peak
  process RSS** on Python 3.11.2 with local embedded PostgreSQL 16.2. All 10,000 offers were resolved
  into new products and committed, with 10,000 synthetic schema-gap observations. This includes CSV
  reading, validation, quantity normalization, entity resolution and its product writes, offer/SCD2
  persistence, and schema-gap persistence. Database/schema setup, migrations, and synthetic CSV
  generation are outside the timed interval; peak RSS is the process high-water mark for the whole
  benchmark command. Re-run against a disposable PostgreSQL database with
  `DATABASE_URL=... python scripts/benchmark_10k_sync.py --rows 10000`. The script uses a unique
  temporary schema and drops it afterward; the database role needs schema-creation privileges and
  `pg_trgm` available in `public`.
- **Resolution scorer smoke test:** **100% / 100% top-1 precision / recall (3/3)** on the checked-in
  fixture, ranking only provided candidates with the local scoring function. This is not an
  end-to-end resolver evaluation or a representative quality estimate. Re-run with
  `PYTHONPATH=src python scripts/evaluate_resolution_fixture.py`.
- **Test suite:** **142 passed** against PostgreSQL 16 in the local validation run. CI also runs the
  PostgreSQL integration tests against PostgreSQL 16.

## Design notes and rationale

See [`docs/what and why/01-foundation.md`](docs/what%20and%20why/01-foundation.md),
[`docs/what and why/02-scd2-and-schema-gap-storage.md`](docs/what%20and%20why/02-scd2-and-schema-gap-storage.md),
[`docs/what and why/03-partner-adapters-and-dlq-isolation.md`](docs/what%20and%20why/03-partner-adapters-and-dlq-isolation.md),
[`docs/what and why/04-hybrid-resolution-and-overrides.md`](docs/what%20and%20why/04-hybrid-resolution-and-overrides.md),
[`docs/what and why/05-bad-feed-circuit-breaker-shrinkflation-substitutes.md`](docs/what%20and%20why/05-bad-feed-circuit-breaker-shrinkflation-substitutes.md),
and [`docs/what and why/06-api-cli-and-fault-injection.md`](docs/what%20and%20why/06-api-cli-and-fault-injection.md)
for contracts, decisions, and operational boundaries.
