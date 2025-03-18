"""Bounded PostgreSQL connection setup."""

import os
from typing import Any

import psycopg
from psycopg import Connection


def connect_database(
    database_url: str | None = None, *, read_only: bool = False
) -> Connection[tuple[Any, ...]]:
    """Connect with bounded timeouts, optionally making every transaction read-only."""
    dsn = database_url or os.environ.get("DATABASE_URL")
    if not dsn:
        raise ValueError("database URL is required; pass it or set DATABASE_URL")
    options = "-c statement_timeout=15000 -c lock_timeout=5000"
    if read_only:
        options += " -c default_transaction_read_only=on"
    return psycopg.connect(
        dsn,
        connect_timeout=5,
        application_name="basketdiff",
        options=options,
    )
