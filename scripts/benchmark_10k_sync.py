"""Benchmark the complete CSV-to-PostgreSQL sync path, including entity resolution."""

import argparse
import csv
import resource
import tempfile
import time
from pathlib import Path
from uuid import uuid4

import psycopg
from psycopg import sql

from basketdiff.cli import ingest_csv_snapshot
from basketdiff.db.connection import connect_database
from basketdiff.db.migrations import apply_migrations


def _write_feed(path: Path, rows: int) -> None:
    """Generate clean synthetic products with unrelated names to exercise creates."""
    with path.open("w", newline="", encoding="utf-8") as output:
        writer = csv.writer(output)
        writer.writerow(("sku", "title", "price", "quantity_text", "benchmark_extra"))
        for index in range(rows):
            writer.writerow(
                (
                    f"benchmark-sku-{index:05d}",
                    f"Benchmark {uuid4().hex}",
                    "19.99",
                    "500 g",
                    "synthetic",
                )
            )


def benchmark(rows: int) -> None:
    """Run the same ingestion function as the CLI in a disposable schema."""
    store = f"benchmark-{uuid4().hex}"
    schema = f"basketdiff_benchmark_{uuid4().hex}"
    connection = connect_database()
    schema_created = False
    try:
        extension = connection.execute(
            """
            SELECT 1
            FROM pg_extension
            WHERE extname = 'pg_trgm' AND extnamespace = 'public'::regnamespace
            """
        ).fetchone()
        if extension is None:
            connection.execute("CREATE EXTENSION IF NOT EXISTS pg_trgm WITH SCHEMA public")
            connection.commit()
        connection.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        connection.commit()
        schema_created = True
        connection.execute(sql.SQL("SET search_path TO {}, public").format(sql.Identifier(schema)))
        connection.commit()
        apply_migrations(connection)

        with tempfile.TemporaryDirectory(prefix="basketdiff-benchmark-") as temp_dir:
            feed_path = Path(temp_dir) / "offers.csv"
            _write_feed(feed_path, rows)
            started = time.perf_counter()
            _, result = ingest_csv_snapshot(connection, store, feed_path)
            elapsed = time.perf_counter() - started

        peak_rss_mib = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024
        print(
            f"rows={rows} new_offers={result.new_offers} "
            f"schema_gaps={result.schema_gaps_recorded} elapsed_seconds={elapsed:.3f} "
            f"rows_per_second={rows / elapsed:.0f} peak_process_rss_mib={peak_rss_mib:.1f}"
        )
    finally:
        connection.rollback()
        connection.close()
        if schema_created:
            with connect_database() as cleanup:
                cleanup.execute(
                    sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema))
                )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=10_000, help="number of synthetic offers")
    args = parser.parse_args()
    if args.rows < 1:
        parser.error("--rows must be at least 1")
    try:
        benchmark(args.rows)
    except (ValueError, OSError, psycopg.Error) as error:
        parser.exit(2, f"benchmark failed: {error}\n")


if __name__ == "__main__":
    main()
