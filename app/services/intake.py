"""Store every incoming alert (from the stream, the backfill or the API) before anything else.

Routing on arrival:
* inside the entry window  -> tickers PENDING, eligible now
* otherwise (night, weekend, holiday, after NO_NEW_ENTRY_AFTER)
                           -> tickers DEFERRED, eligible at the next deferred run (09:20)
Nothing is dropped: an alert without tickers or with a broken payload is still stored (COMPLETED).
"""

from __future__ import annotations

import logging
from collections.abc import Iterable
from typing import Any

from pydantic import ValidationError
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.activity import log_event
from app.db import utcnow
from app.market_calendar import Clock, MarketCalendar
from app.models import Alert, AlertStatus, AlertTicker, TickerStatus
from app.schemas import AlertPayload

log = logging.getLogger(__name__)

SCAN_TITLE = "Technical scan ("  # how the UI's Market scan and the scheduled scan title their alerts


def scan_side(title: str | None) -> str | None:
    """BUY or SELL when the alert is a market scan that reads bullish or bearish; None for news."""
    if not title or not title.startswith(SCAN_TITLE):
        return None
    label = title.partition(" reads ")[2].partition(" (")[0].lower()
    return "BUY" if "bullish" in label else "SELL" if "bearish" in label else None


async def log_stock_status(session: AsyncSession, tickers: Iterable[AlertTicker]) -> None:
    """Activity log: the new status of each stock of an alert."""
    tickers = list(tickers)
    if not tickers:
        return
    rows = await session.execute(select(Alert.id, Alert.article_id).where(Alert.id.in_({t.alert_id for t in tickers})))
    article_of = dict(rows.tuples().all())
    for t in tickers:
        log_event(
            "stock.status",
            status=t.status,
            message=t.status_reason,
            symbol=t.symbol,
            article_id=article_of.get(t.alert_id),
            alert_id=t.alert_id,
            decision_id=t.decision_id,
            position_id=t.position_id,
            eligible_at=t.eligible_at,
            retry_count=t.retry_count,
        )


class AlertIntake:
    def __init__(self, sessionmaker: async_sessionmaker[AsyncSession], calendar: MarketCalendar, clock: Clock) -> None:
        self.sessionmaker = sessionmaker
        self.calendar = calendar
        self.clock = clock

    async def store(self, raw: dict[str, Any], source: str, stream_id: str | None = None) -> int | None:
        """Persist one alert. Returns the new alert id, or None if this article was already stored."""
        now = self.clock.now()
        try:
            p = AlertPayload.model_validate(raw)
            invalid_reason = None
        except ValidationError as exc:
            p = AlertPayload()
            invalid_reason = f"INVALID_PAYLOAD: {str(exc)[:300]}"
            p.article_id = raw.get("article_id") if isinstance(raw.get("article_id"), int) else None

        if p.article_id is not None:
            async with self.sessionmaker() as s:
                if await s.scalar(select(Alert.id).where(Alert.article_id == p.article_id)):
                    return None

        in_window = self.calendar.in_entry_window(now)
        alert = Alert(
            article_id=p.article_id,
            cluster_id=p.cluster_id,
            source=source,
            stream_id=stream_id,
            payload=raw,
            title=p.title,
            tickers=p.tickers,
            urgency_score=p.urgency_score,
            published_at=p.published_at,
            ingested_at=p.ingested_at,
            received_at=now,
            received_in_market_hours=self.calendar.is_market_open(now),
            status=AlertStatus.RECEIVED,
            order_placed=False,
            updated_at=now,
        )
        tickers: list[AlertTicker] = []
        if invalid_reason:
            alert.status, alert.outcome_summary = AlertStatus.COMPLETED, invalid_reason
        elif p.type != "news_signal":
            alert.status, alert.outcome_summary = AlertStatus.COMPLETED, f"UNSUPPORTED_TYPE: {p.type}"
        elif not p.tickers:
            alert.status, alert.outcome_summary = AlertStatus.COMPLETED, "NO_TICKERS"
        else:
            eligible = now if in_window else self.calendar.deferred_run_at(now)
            status = TickerStatus.PENDING if in_window else TickerStatus.DEFERRED
            alert.status = AlertStatus.PROCESSING if in_window else AlertStatus.DEFERRED
            tickers = [
                AlertTicker(
                    symbol=sym,
                    status=status,
                    eligible_at=eligible,
                    deferred=not in_window,
                    retry_count=0,
                    created_at=now,
                    updated_at=now,
                )
                for sym in p.tickers
            ]
        try:
            async with self.sessionmaker() as s, s.begin():
                s.add(alert)
                await s.flush()
                for t in tickers:
                    t.alert_id = alert.id
                    s.add(t)
                await s.flush()
                log_event(
                    "alert.received",
                    status=alert.status,
                    message=alert.title or alert.outcome_summary,
                    article_id=alert.article_id,
                    alert_id=alert.id,
                    source=source,
                    stream_id=stream_id,
                    tickers=p.tickers,
                    urgency_score=p.urgency_score,
                )
                await log_stock_status(s, tickers)
        except IntegrityError:
            log.info("alert for article %s already stored (concurrent insert)", p.article_id)
            return None
        log.info(
            "stored alert %s (article %s, %s) tickers=%s status=%s",
            alert.id,
            p.article_id,
            source,
            p.tickers,
            alert.status,
        )
        return alert.id


async def refresh_alert_status(session: AsyncSession, alert_ids: Iterable[int]) -> None:
    """Recompute each alert's status / order_placed / outcome_summary from its tickers."""
    ids = sorted(set(alert_ids))
    if not ids:
        return
    rows = (await session.execute(select(AlertTicker).where(AlertTicker.alert_id.in_(ids)))).scalars().all()
    by_alert: dict[int, list[AlertTicker]] = {}
    for t in rows:
        by_alert.setdefault(t.alert_id, []).append(t)
    for alert in (await session.execute(select(Alert).where(Alert.id.in_(ids)))).scalars():
        ts = by_alert.get(alert.id, [])
        if not ts:
            continue
        statuses = {t.status for t in ts}
        if statuses <= set(TickerStatus.FINAL) or all(
            t.status in TickerStatus.FINAL or (t.status == TickerStatus.DATA_UNAVAILABLE and t.eligible_at is None) for t in ts
        ):
            alert.status = AlertStatus.COMPLETED
        elif statuses & {TickerStatus.PENDING, TickerStatus.EVALUATING} or any(
            t.status == TickerStatus.DATA_UNAVAILABLE for t in ts
        ):
            alert.status = AlertStatus.PROCESSING
        else:
            alert.status = AlertStatus.DEFERRED
        alert.order_placed = any(t.status == TickerStatus.ORDER_PLACED for t in ts)
        alert.outcome_summary = ", ".join(
            f"{t.symbol}: {t.status}" + (f" ({t.status_reason})" if t.status_reason else "") for t in ts
        )[:2000]
        alert.updated_at = utcnow()
