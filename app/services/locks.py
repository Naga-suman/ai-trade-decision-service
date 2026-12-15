"""Job locks: a PostgreSQL advisory lock so two instances never run the same job,
plus an in-process lock (the only guard on SQLite, which is used in tests)."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

log = logging.getLogger(__name__)

LOCK_KEYS = {
    "exits": 915_220_101,
    "archive": 915_220_102,
    "pre_open": 915_220_103,
    "dispatch": 915_220_104,
    "charges": 915_220_105,
    "journal": 915_220_106,
}
_local: dict[str, asyncio.Lock] = {}


@asynccontextmanager
async def job_lock(engine: AsyncEngine, name: str) -> AsyncIterator[bool]:
    """Yields True if this caller holds the lock, False if the job is already running elsewhere."""
    local = _local.setdefault(name, asyncio.Lock())
    if local.locked():
        yield False
        return
    async with local:
        if engine.dialect.name != "postgresql":
            yield True
            return
        key = LOCK_KEYS[name]
        async with engine.connect() as conn:
            got = await conn.scalar(text("SELECT pg_try_advisory_lock(:k)"), {"k": key})
            await conn.commit()
            if not got:
                log.info("job %s already running on another instance; skipping", name)
                yield False
                return
            try:
                yield True
            finally:
                await conn.execute(text("SELECT pg_advisory_unlock(:k)"), {"k": key})
                await conn.commit()
