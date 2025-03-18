"""Connection setup tests for read-only API sessions."""

from typing import Any

import basketdiff.db.connection as db_connection


def test_read_only_connection_sets_postgres_session_default(monkeypatch) -> None:
    captured: dict[str, Any] = {}

    def fake_connect(*args: Any, **kwargs: Any) -> object:
        captured["args"] = args
        captured["kwargs"] = kwargs
        return object()

    monkeypatch.setattr(db_connection.psycopg, "connect", fake_connect)

    db_connection.connect_database("postgresql://reader/db", read_only=True)

    assert captured["args"] == ("postgresql://reader/db",)
    assert captured["kwargs"]["options"] == (
        "-c statement_timeout=15000 -c lock_timeout=5000 -c default_transaction_read_only=on"
    )
