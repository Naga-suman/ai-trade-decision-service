"""Redis Stream consumer: no alert is lost.

* consumer group created at id 0 on first start, so alerts written before this
  service ever ran are read too (duplicates are no-ops: article_id is unique);
* a message is ACKed only after the alert is committed to Postgres; if the DB
  write fails, it stays pending and is retried;
* on start, this consumer first re-reads its own pending messages, and every
  minute claims messages a crashed consumer left pending (XAUTOCLAIM).
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from collections.abc import Callable
from typing import Any

import redis.asyncio as aioredis

from app.config import Settings
from app.services.intake import AlertIntake

log = logging.getLogger(__name__)


class StreamListener:
    def __init__(
        self,
        settings: Settings,
        redis: aioredis.Redis,
        intake: AlertIntake,
        on_new_alert: Callable[[], None] | None = None,
    ) -> None:
        self.s = settings
        self.redis = redis
        self.intake = intake
        self.on_new_alert = on_new_alert or (lambda: None)
        self.stream = settings.alert_stream
        self.group = settings.consumer_group
        self.consumer = settings.consumer_name
        self.processed = 0
        self.last_message_at: float | None = None

    async def ensure_group(self) -> None:
        try:
            await self.redis.xgroup_create(self.stream, self.group, id="0", mkstream=True)
            log.info("created consumer group %s on %s", self.group, self.stream)
        except aioredis.ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise

    async def handle(self, msg_id: str, fields: dict[str, Any]) -> bool:
        """Store one message, then ACK. Returns False (no ACK) if it must be retried."""
        raw = fields.get("payload")
        try:
            payload = json.loads(raw) if isinstance(raw, str) else dict(fields)
            if not isinstance(payload, dict):
                raise ValueError("payload is not an object")
        except (ValueError, TypeError) as exc:
            payload = {"_unparseable": str(raw)[:5000], "_error": str(exc)}
        try:
            stored = await self.intake.store(payload, source="STREAM", stream_id=msg_id)
        except Exception:
            log.exception("could not store stream message %s; leaving it pending for retry", msg_id)
            return False
        await self.redis.xack(self.stream, self.group, msg_id)
        self.processed += 1
        self.last_message_at = time.time()
        if stored:
            self.on_new_alert()
        return True

    async def _process(self, entries: list[Any]) -> int:
        ok = 0
        for _stream, messages in entries or []:
            for msg_id, fields in messages:
                if fields is None:  # deleted while pending
                    await self.redis.xack(self.stream, self.group, msg_id)
                    continue
                ok += await self.handle(msg_id, fields)
        return ok

    async def drain_own_pending(self) -> int:
        total = 0
        while True:
            entries = await self.redis.xreadgroup(self.group, self.consumer, {self.stream: "0"}, count=100)
            if not entries or not entries[0][1]:
                return total
            handled = await self._process(entries)
            total += handled
            if handled == 0:  # nothing could be stored (DB down): stop and retry later
                return total

    async def reclaim(self) -> int:
        try:
            result = await self.redis.xautoclaim(
                self.stream,
                self.group,
                self.consumer,
                min_idle_time=self.s.stream_reclaim_idle_ms,
                start_id="0-0",
                count=100,
            )
        except aioredis.ResponseError as exc:
            log.warning("xautoclaim failed: %s", exc)
            return 0
        messages = result[1] if len(result) > 1 else []
        if not messages:
            return 0
        log.info("reclaimed %d pending alert(s) from stalled consumers", len(messages))
        return await self._process([(self.stream, messages)])

    async def pending_count(self) -> int:
        try:
            info = await self.redis.xpending(self.stream, self.group)
            return int(info.get("pending", 0) if isinstance(info, dict) else info[0])
        except Exception:
            return -1

    async def run_forever(self) -> None:
        backoff = 1.0
        last_reclaim = 0.0
        while True:
            try:
                await self.ensure_group()
                await self.drain_own_pending()
                while True:
                    if time.monotonic() - last_reclaim > 60:
                        last_reclaim = time.monotonic()
                        await self.reclaim()
                        await self.drain_own_pending()
                    entries = await self.redis.xreadgroup(
                        self.group, self.consumer, {self.stream: ">"}, count=50, block=self.s.stream_block_ms
                    )
                    if entries:
                        await self._process(entries)
                    backoff = 1.0
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.error("stream listener error: %s; reconnecting in %.0fs", exc, backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 60)
