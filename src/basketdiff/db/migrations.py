"""Checksum-verified, transactional SQL migration runner."""

import hashlib
import re
from pathlib import Path
from typing import Any

from psycopg import Connection

_DEFAULT_MIGRATIONS = Path(__file__).parent / "migrations"
_MIGRATION_NAME = re.compile(r"^[0-9]{4}_[a-z0-9_]+\.sql$")
_MIGRATION_LOCK_ID = 7_361_215_088_002_101_947


def apply_migrations(
    connection: Connection[tuple[Any, ...]], migrations_dir: Path | None = None
) -> tuple[str, ...]:
    """Apply ordered migrations once and fail if an applied migration was edited."""
    directory = migrations_dir or _DEFAULT_MIGRATIONS
    files = sorted(directory.glob("*.sql"))
    if any(_MIGRATION_NAME.fullmatch(file.name) is None for file in files):
        raise ValueError("migration names must match NNNN_lowercase_name.sql")
    if not files:
        raise ValueError(f"no SQL migrations found in {directory}")

    applied_now: list[str] = []
    with connection.transaction():
        connection.execute("SELECT pg_advisory_xact_lock(%s)", (_MIGRATION_LOCK_ID,))
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS schema_migrations (
                version text PRIMARY KEY,
                checksum char(64) NOT NULL,
                applied_at timestamptz NOT NULL DEFAULT clock_timestamp()
            )
            """
        )
        existing = {
            version: checksum
            for version, checksum in connection.execute(
                "SELECT version, checksum FROM schema_migrations"
            ).fetchall()
        }
        for migration in files:
            sql_text = migration.read_text(encoding="utf-8")
            checksum = hashlib.sha256(sql_text.encode("utf-8")).hexdigest()
            prior_checksum = existing.get(migration.name)
            if prior_checksum is not None:
                if prior_checksum.strip() != checksum:
                    raise RuntimeError(f"applied migration checksum mismatch: {migration.name}")
                continue
            connection.execute(sql_text, prepare=False)
            connection.execute(
                "INSERT INTO schema_migrations (version, checksum) VALUES (%s, %s)",
                (migration.name, checksum),
            )
            applied_now.append(migration.name)
    return tuple(applied_now)
