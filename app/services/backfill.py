"""Safety net: ask news-signals' REST API for alerts the stream never delivered.

Covers the cases the stream cannot: news-signals failed to XADD, or the stream
was trimmed before this service read it. Duplicate articles are no-ops.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from datetime import datetime, timedelta

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.config import Settings
from app.db import utcnow
from app.gateways.news import NewsSignalsClient, article_to_alert_payload
from app.market_calendar import Clock
from app.models import ConsumerState
from app.services.intake import AlertIntake

log = logging.getLogger(__name__)
STATE_KEY = "backfill_last_ingested_at"


class Backfiller:
    def __init__(
        self,
        settings: Settings,
        sessionmaker: async_sessionmaker[AsyncSession],
        client: NewsSignalsClient,
        intake: AlertIntake,
        clock: Clock,
        on_new_alert: Callable[[], None] | None = None,
    ) -> None:
        self.s = settings
        self.sessionmaker = sessionmaker
        self.client = client
        self.intake = intake
        self.clock = clock
        self.on_new_alert = on_new_alert or (lambda: None)

    async def _since(self) -> datetime:
        async with self.sessionmaker() as s:
            row = await s.get(ConsumerState, STATE_KEY)
        if row:
            return datetime.fromisoformat(row.value) - timedelta(minutes=self.s.alert_backfill_overlap_minutes)
        return self.clock.now() - timedelta(hours=self.s.alert_backfill_initial_hours)

    async def run(self) -> dict[str, int]:
        since = await self._since()
        try:
            articles = await self.client.articles_since(since)
        except Exception as exc:
            log.warning("backfill: news-signals unavailable: %s", exc)
            return {"error": 1}
        added, newest = 0, None
        for art in articles:
            ingested = art.get("ingested_at")
            if ingested:
                ts = datetime.fromisoformat(str(ingested).replace("Z", "+00:00"))
                newest = ts if newest is None or ts > newest else newest
            payload = article_to_alert_payload(art, self.s.alert_sentiment_threshold)
            if payload and await self.intake.store(payload, source="BACKFILL"):
                added += 1
        if newest:
            async with self.sessionmaker() as s, s.begin():
                row = await s.scalar(select(ConsumerState).where(ConsumerState.key == STATE_KEY))
                if row:
                    row.value, row.updated_at = newest.isoformat(), utcnow()
                else:
                    s.add(ConsumerState(key=STATE_KEY, value=newest.isoformat()))
        if added:
            log.warning("backfill recovered %d alert(s) the stream did not deliver", added)
            self.on_new_alert()
        return {"articles": len(articles), "recovered": added}
