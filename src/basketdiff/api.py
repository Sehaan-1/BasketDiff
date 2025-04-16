# ruff: noqa: B008
"""Read-only FastAPI surface for catalog history and operational status."""

import os
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Any

import psycopg
from fastapi import Depends, FastAPI, HTTPException, Query
from psycopg import Connection

from basketdiff.db.analytics import (
    find_price_changes,
    find_shrinkflation,
    get_product_offers,
    rank_substitutes,
)
from basketdiff.db.connection import connect_database
from basketdiff.db.migrations import apply_migrations
from basketdiff.db.queries import (
    DEFAULT_FRESHNESS_SLA_SECONDS,
    get_freshness_report,
    get_product_history,
    get_schema_change_report,
    get_schema_gaps,
)
from basketdiff.errors import BasketDiffError


def _http_error(error: ValueError) -> HTTPException:
    """Map a domain failure to HTTP using its declared status code."""
    status_code = error.status_code if isinstance(error, BasketDiffError) else 400
    return HTTPException(status_code=status_code, detail=str(error))


def create_app() -> FastAPI:
    """Build an app that migrates once at startup and uses read-only request connections."""

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        migrator_url = os.environ.get("MIGRATOR_DATABASE_URL")
        with connect_database(migrator_url) as conn:
            apply_migrations(conn)
        yield

    app = FastAPI(title="BasketDiff", version="0.1.0", lifespan=lifespan)

    def connection() -> Iterator[Connection[tuple[Any, ...]]]:
        try:
            with connect_database(read_only=True) as conn:
                yield conn
        except (ValueError, psycopg.Error) as error:
            raise HTTPException(status_code=503, detail="database unavailable") from error

    @app.get("/products/{id}/history")
    def product_history(
        id: str,
        limit: int = Query(default=100, ge=1, le=500),
        offset: int = Query(default=0, ge=0),
        conn: Connection[tuple[Any, ...]] = Depends(connection),
    ) -> Any:
        try:
            history = get_product_history(conn, id, limit=limit, offset=offset)
        except ValueError as error:
            raise _http_error(error) from error
        if history is None:
            raise HTTPException(status_code=404, detail="product not found")
        return history

    @app.get("/products/{id}/offers")
    def product_offers(
        id: str,
        limit: int = Query(default=100, ge=1, le=500),
        offset: int = Query(default=0, ge=0),
        conn: Connection[tuple[Any, ...]] = Depends(connection),
    ) -> Any:
        try:
            offers = get_product_offers(conn, id, limit=limit, offset=offset)
        except ValueError as error:
            raise _http_error(error) from error
        if offers is None:
            raise HTTPException(status_code=404, detail="product not found")
        return offers

    @app.get("/alerts/shrinkflation")
    def shrinkflation_alerts(
        store: str | None = None,
        limit: int = Query(default=100, ge=1, le=500),
        offset: int = Query(default=0, ge=0),
        conn: Connection[tuple[Any, ...]] = Depends(connection),
    ) -> Any:
        try:
            return find_shrinkflation(conn, store=store, limit=limit, offset=offset)
        except ValueError as error:
            raise _http_error(error) from error

    @app.get("/alerts/price-changes")
    def price_change_alerts(
        store: str | None = None,
        direction: str | None = None,
        days: int | None = Query(default=None, ge=1),
        limit: int = Query(default=100, ge=1, le=500),
        offset: int = Query(default=0, ge=0),
        conn: Connection[tuple[Any, ...]] = Depends(connection),
    ) -> Any:
        kwargs: dict[str, Any] = {"store": store, "limit": limit, "offset": offset}
        if direction is not None:
            kwargs["direction"] = direction
        if days is not None:
            kwargs["days"] = days
        try:
            return find_price_changes(conn, **kwargs)
        except ValueError as error:
            raise _http_error(error) from error

    @app.get("/substitutes/{sku}")
    def substitutes(
        sku: str,
        store: str,
        excluded_allergens: list[str] = Query(default=[]),
        excluded_dietary_tags: list[str] = Query(default=[]),
        limit: int = Query(default=100, ge=1, le=500),
        offset: int = Query(default=0, ge=0),
        conn: Connection[tuple[Any, ...]] = Depends(connection),
    ) -> Any:
        try:
            return rank_substitutes(
                conn,
                store,
                sku,
                excluded_allergens=excluded_allergens,
                excluded_dietary_tags=excluded_dietary_tags,
                limit=limit,
                offset=offset,
            )
        except ValueError as error:
            raise _http_error(error) from error

    @app.get("/schema-gaps")
    def schema_gaps(
        store: str | None = None,
        limit: int = Query(default=100, ge=1, le=500),
        offset: int = Query(default=0, ge=0),
        conn: Connection[tuple[Any, ...]] = Depends(connection),
    ) -> Any:
        try:
            return get_schema_gaps(conn, store=store, limit=limit, offset=offset)
        except ValueError as error:
            raise _http_error(error) from error

    @app.get("/schema-gaps/report")
    def schema_gap_report(
        store: str | None = None,
        since: datetime | None = None,
        limit: int = Query(default=100, ge=1, le=500),
        conn: Connection[tuple[Any, ...]] = Depends(connection),
    ) -> Any:
        try:
            return get_schema_change_report(conn, store=store, since=since, limit=limit)
        except ValueError as error:
            raise _http_error(error) from error

    @app.get("/health/freshness")
    def freshness(
        sla_seconds: int = Query(default=DEFAULT_FRESHNESS_SLA_SECONDS, ge=1),
        conn: Connection[tuple[Any, ...]] = Depends(connection),
    ) -> Any:
        try:
            report = get_freshness_report(conn, sla_seconds=sla_seconds)
        except ValueError as error:
            raise _http_error(error) from error
        return report

    return app


app = create_app()
