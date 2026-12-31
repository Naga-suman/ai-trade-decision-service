"""Keep the 09:20 run short: only the strongest stocks that waited for the market to open.

Every waiting stock costs history downloads and AI calls, and new alerts wait for the whole
batch. On 2026-12-31 about 300 waiting stocks held up every decision until 13:19.
"""

from __future__ import annotations

import logging
import re
from datetime import datetime
from itertools import zip_longest

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.models import Alert, AlertTicker, TickerStatus
from app.services.intake import log_stock_status, refresh_alert_status, scan_side

log = logging.getLogger(__name__)

BACKLOG_LIMIT = "OVERNIGHT_LIMIT"  # status_reason of the stocks left out
_SIGNALS = re.compile(r"\((\d+) bullish / (\d+) bearish signals\)")


def strength(alert: Alert) -> tuple[float, float]:
    """How strong an alert is among its own kind; the second number breaks ties."""
    if scan_side(alert.title):
        found = _SIGNALS.search(alert.title or "")
        up, down = (int(found[1]), int(found[2])) if found else (0, 0)
        return (abs(up - down) / (up + down) if up + down else 0.0, up + down)
    p = alert.payload or {}
    sentiment = p.get("sentiment_score")
    return (
        (alert.urgency_score or 0) + (1 if p.get("is_breaking") else 0),
        abs(sentiment) if isinstance(sentiment, int | float) else 0.0,
    )


def strongest(rows: list[tuple[AlertTicker, Alert]], limit: int) -> set[str]:
    """The ``limit`` best stocks, taking news and market scans in turn: their scores don't compare."""
    best: dict[bool, dict[str, tuple[float, float]]] = {True: {}, False: {}}
    for t, a in rows:
        kind = best[scan_side(a.title) is not None]
        kind[t.symbol] = max(kind.get(t.symbol, (0.0, 0.0)), strength(a))
    ranked = [sorted(kind, key=lambda sym: kind[sym], reverse=True) for kind in (best[False], best[True])]
    keep: dict[str, None] = {}
    for pair in zip_longest(*ranked):
        for symbol in pair:
            if symbol is not None and len(keep) < limit:
                keep[symbol] = None
    return set(keep)


async def trim_backlog(sessionmaker: async_sessionmaker[AsyncSession], *, due: datetime, now: datetime, limit: int) -> int:
    """Drop all but the strongest ``limit`` stocks waiting for the run at ``due`` (0 = no limit)."""
    if limit <= 0:
        return 0
    async with sessionmaker() as s, s.begin():
        rows = [
            (t, a)
            for t, a in (
                await s.execute(
                    select(AlertTicker, Alert)
                    .join(Alert, Alert.id == AlertTicker.alert_id)
                    .where(AlertTicker.status == TickerStatus.DEFERRED, AlertTicker.eligible_at <= due)
                )
            ).all()
        ]
        keep = strongest(rows, limit)
        dropped = [t for t, _ in rows if t.symbol not in keep]
        for t in dropped:
            t.status, t.status_reason, t.eligible_at, t.updated_at = TickerStatus.IGNORED, BACKLOG_LIMIT, None, now
        await refresh_alert_status(s, [t.alert_id for t in dropped])
        await log_stock_status(s, dropped)
    if dropped:
        log.info("overnight backlog: kept the strongest %d stock(s), left out %d", len(keep), len({t.symbol for t in dropped}))
    return len(dropped)
