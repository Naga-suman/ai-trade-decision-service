"""FastAPI app; the lifespan starts the stream listener, the entry dispatcher and the scheduler."""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.activity import activity
from app.api.routes import public, router
from app.config import get_settings
from app.container import Container, build_container
from app.logging_setup import configure_logging
from app.scheduler import build_scheduler

log = logging.getLogger(__name__)


def run_migrations(database_url: str) -> None:
    from alembic import command
    from alembic.config import Config

    from app.config import BASE_DIR

    cfg = Config(str(BASE_DIR / "alembic.ini"))
    cfg.set_main_option("script_location", str(BASE_DIR / "migrations"))
    cfg.attributes["dburl"] = database_url
    command.upgrade(cfg, "head")


async def start_background(c: Container) -> list[asyncio.Task]:
    await c.evaluator.recover()
    await c.panel.refresh_models()
    return [
        asyncio.create_task(c.listener.run_forever(), name="stream-listener"),
        asyncio.create_task(c.evaluator.run_forever(), name="entry-dispatcher"),
    ]


def create_app(container: Container | None = None, start_workers: bool = True) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        settings = get_settings() if container is None else container.settings
        configure_logging(settings.log_level)
        if container is None and settings.migrate_on_start:
            await asyncio.to_thread(run_migrations, settings.sync_database_url)
        c = container or build_container(settings)
        app.state.container = c
        if not settings.service_api_key:
            log.warning("SERVICE_API_KEY is empty: the admin API is open to anyone who can reach this port")
        log.info("starting (DRY_RUN=%s)", settings.dry_run)
        tasks: list[asyncio.Task] = []
        scheduler = None
        if start_workers:
            if settings.activity_stream:
                activity.start(c.redis, "ai-trade-decision-service", settings.activity_stream)
            tasks = await start_background(c)
            scheduler = build_scheduler(c)
            scheduler.start()
        try:
            yield
        finally:
            if scheduler:
                scheduler.shutdown(wait=False)
            for t in tasks:
                t.cancel()
            for t in tasks:
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await t
            await activity.stop()
            if container is None:
                await c.aclose()

    app = FastAPI(title="ai-trade-decision-service", version="0.1.0", lifespan=lifespan)
    app.include_router(public)
    app.include_router(router, prefix="/api/v1")
    return app


app = create_app()
