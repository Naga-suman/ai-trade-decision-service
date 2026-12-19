"""Call-and-forget activity log.

    from app.activity import log_event
    log_event("alert.received", status="OK", symbol="INFY", article_id=12, anything="else")

``log_event`` only puts the event in memory and returns: it never waits, never raises and does nothing
until ``start`` was called. One background task sends the events to a Redis stream in batches;
logging-service reads the stream and does the rest (saving, archiving, the day view in the UI).
When Redis is down events wait in memory; the oldest are dropped once ``MAX_WAITING`` is reached,
and the number dropped is logged too.

The same file is used in every service. The original is logging-service/client/activity.py.
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import gzip
import json
import logging
import uuid
from collections import deque
from collections.abc import Iterator
from contextvars import ContextVar
from datetime import UTC, datetime
from typing import Any

log = logging.getLogger(__name__)

MAX_WAITING = 20_000  # events kept in memory while Redis is down
BATCH = 100
COMPRESS_OVER = 2_000  # characters
COLUMNS = ("status", "message", "symbol", "article_id", "evaluation_id", "run_id", "duration_ms", "response")

_context: ContextVar[dict[str, Any] | None] = ContextVar("activity_context", default=None)


@contextlib.contextmanager
def activity_context(**fields: Any) -> Iterator[None]:
    """Every event logged inside this block, also by tasks started in it, gets these fields."""
    token = _context.set({**(_context.get() or {}), **fields})
    try:
        yield
    finally:
        _context.reset(token)


def new_evaluation_id() -> str:
    return str(uuid.uuid4())


def pack(event: dict[str, Any]) -> dict[str, str]:
    text = json.dumps(event, default=str, separators=(",", ":"))
    if len(text) <= COMPRESS_OVER:
        return {"e": text}
    return {"z": base64.b64encode(gzip.compress(text.encode())).decode()}


class ActivityLog:
    def __init__(self) -> None:
        self.service = ""
        self.stream = ""
        self.maxlen = 0
        self.redis: Any = None
        self.waiting: deque[dict[str, Any]] = deque()
        self.dropped = 0
        self._sending: list[dict[str, Any]] = []
        self._task: asyncio.Task | None = None

    def start(self, redis: Any, service: str, stream: str = "activity:events", maxlen: int = 200_000) -> None:
        self.redis, self.service, self.stream, self.maxlen = redis, service, stream, maxlen
        self._task = asyncio.get_running_loop().create_task(self._run(), name="activity-log")

    async def stop(self, timeout: float = 5) -> None:  # noqa: ASYNC109
        """Send what is still waiting, then stop."""
        if self._task is None:
            return
        self._task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await self._task
        self._task = None
        try:
            await asyncio.wait_for(self.flush(), timeout)
        except Exception as exc:
            log.warning("activity log: %d event(s) not sent: %s", len(self.waiting) + len(self._sending), exc)
        self.waiting.clear()
        self._sending = []

    def add(self, type: str, fields: dict[str, Any]) -> None:
        if self._task is None:
            return
        try:
            fields = {**(_context.get() or {}), **fields}
            event = {k: fields.pop(k) for k in COLUMNS if k in fields}
            event |= {"id": str(uuid.uuid4()), "ts": datetime.now(UTC).isoformat(), "service": self.service, "type": type}
            event["data"] = fields
            if len(self.waiting) >= MAX_WAITING:
                self.waiting.popleft()
                self.dropped += 1
            self.waiting.append(event)
        except Exception:  # logging must never break the caller
            log.exception("activity log: could not add %s", type)

    async def flush(self) -> None:
        while self._sending or self.waiting:
            if not self._sending:
                if self.dropped:
                    dropped, self.dropped = self.dropped, 0
                    self.add("log.dropped", {"status": "FAILED", "message": f"{dropped} event(s) lost", "count": dropped})
                while self.waiting and len(self._sending) < BATCH:
                    self._sending.append(self.waiting.popleft())
            messages = await asyncio.to_thread(self._pack_all, self._sending)
            async with self.redis.pipeline(transaction=False) as pipe:
                for message in messages:
                    pipe.xadd(self.stream, message, maxlen=self.maxlen, approximate=True)
                await pipe.execute()
            self._sending = []  # only now: after an error the same batch is sent again (ids make that safe)

    @staticmethod
    def _pack_all(events: list[dict[str, Any]]) -> list[dict[str, str]]:
        out = []
        for event in events:
            try:
                out.append(pack(event))
            except Exception as exc:
                log.warning("activity log: %s cannot be sent: %s", event.get("type"), exc)
        return out

    async def _run(self) -> None:
        wait = 0.5
        while True:
            try:
                await self.flush()
                wait = 0.5
            except Exception as exc:
                wait = min(wait * 2, 30)
                log.warning("activity log: Redis: %s; %d event(s) waiting, trying again in %.0fs", exc, len(self.waiting), wait)
            await asyncio.sleep(wait)


activity = ActivityLog()


def log_event(type: str, **fields: Any) -> None:
    """Log one event. Known fields: status, message, symbol, article_id, evaluation_id, run_id, duration_ms and
    response (a full analysis answer). Everything else is kept as the event's data."""
    activity.add(type, fields)
