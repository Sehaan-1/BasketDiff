"""FastAPI route and response-contract smoke tests."""

from contextlib import contextmanager
from types import SimpleNamespace
from typing import Any

from fastapi.testclient import TestClient
from psycopg.pq import TransactionStatus

import basketdiff.api as api_module
from basketdiff.api import app, create_app


def test_api_exposes_required_read_endpoints() -> None:
    paths = set(app.openapi()["paths"])
    assert paths == {
        "/products/{id}/history",
        "/alerts/shrinkflation",
        "/substitutes/{sku}",
        "/schema-gaps",
        "/health/freshness",
    }
    assert all(app.openapi()["paths"][path]["get"]["responses"] for path in paths)


def test_substitute_endpoint_exposes_bounded_pagination() -> None:
    operation = app.openapi()["paths"]["/substitutes/{sku}"]["get"]
    parameters = {parameter["name"]: parameter for parameter in operation["parameters"]}

    assert parameters["limit"]["schema"]["default"] == 100
    assert parameters["limit"]["schema"]["maximum"] == 500
    assert parameters["offset"]["schema"]["default"] == 0
    assert parameters["offset"]["schema"]["minimum"] == 0


def test_api_runs_migrations_at_startup_and_uses_read_only_requests(monkeypatch) -> None:
    connection_calls: list[tuple[str | None, bool]] = []
    migration_calls: list[object] = []

    class FakeConnection:
        info = SimpleNamespace(transaction_status=TransactionStatus.IDLE)

        def execute(self, *_args: Any, **_kwargs: Any) -> SimpleNamespace:
            return SimpleNamespace(fetchall=lambda: [])

    @contextmanager
    def fake_connect_database(database_url: str | None = None, *, read_only: bool = False):
        connection_calls.append((database_url, read_only))
        yield FakeConnection()

    def fake_apply_migrations(connection: object) -> tuple[str, ...]:
        migration_calls.append(connection)
        return ()

    monkeypatch.setattr(api_module, "connect_database", fake_connect_database)
    monkeypatch.setattr(api_module, "apply_migrations", fake_apply_migrations)
    monkeypatch.setenv("DATABASE_URL", "postgresql://runtime-user/db")
    monkeypatch.setenv("MIGRATOR_DATABASE_URL", "postgresql://migrator-user/db")

    with TestClient(create_app()) as client:
        assert connection_calls == [("postgresql://migrator-user/db", False)]
        response = client.get("/health/freshness")

    assert response.status_code == 200
    assert connection_calls == [
        ("postgresql://migrator-user/db", False),
        (None, True),
    ]
    assert len(migration_calls) == 1
