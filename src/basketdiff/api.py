# ruff: noqa: B008
"""Read-only FastAPI surface for catalog history and operational status."""

import os
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager
from typing import Any

import psycopg
from fastapi import Depends, FastAPI, HTTPException, Query
from psycopg import Connection

from basketdiff.db.analytics import find_shrinkflation, rank_substitutes
from basketdiff.db.connection import connect_database
from basketdiff.db.migrations import apply_migrations
from basketdiff.db.queries import (
    DEFAULT_FRESHNESS_SLA_SECONDS,
    get_freshness_report,
    get_product_history,
    get_schema_gaps,
)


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
            raise HTTPException(status_code=400, detail=str(error)) from error
        if history is None:
            raise HTTPException(status_code=404, detail="product not found")
        return history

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
            raise HTTPException(status_code=400, detail=str(error)) from error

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
            if "does not exist" in str(error):
                status = 404
            elif "not OUT_OF_STOCK" in str(error):
                status = 409
            else:
                status = 400
            raise HTTPException(status_code=status, detail=str(error)) from error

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
            raise HTTPException(status_code=400, detail=str(error)) from error

    @app.get("/health/freshness")
    def freshness(
        sla_seconds: int = Query(default=DEFAULT_FRESHNESS_SLA_SECONDS, ge=1),
        conn: Connection[tuple[Any, ...]] = Depends(connection),
    ) -> Any:
        try:
            report = get_freshness_report(conn, sla_seconds=sla_seconds)
        except ValueError as error:
            raise HTTPException(status_code=400, detail=str(error)) from error
        return report

    return app


app = create_app()
