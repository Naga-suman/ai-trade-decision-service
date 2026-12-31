"""09:00 on trading days: prepare every stock whose news arrived while the market was closed.

Groups the DEFERRED alert-tickers due at today's deferred run by stock, fetches the
daily picture from analysis-service, and asks the AI panel for a first read.
Stocks are prepared a few at a time (MAX_CONCURRENT_EVALUATIONS).
The result is stored as a PRE_OPEN decision that the 09:20 run includes in its
prompt. No orders are placed here.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections import Counter, defaultdict
from statistics import mean
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.activity import activity_context, new_evaluation_id
from app.ai.base import Vote
from app.ai.prompts import render
from app.ai.registry import AIPanel
from app.config import Settings
from app.gateways.analysis import AnalysisGateway, together
from app.gateways.kite import BrokerGateway, GatewayError
from app.indicators.snapshot import build_snapshot
from app.market_calendar import Clock, MarketCalendar
from app.models import Alert, AlertTicker, TickerStatus
from app.schemas import AIPreOpenVerdict
from app.services.backlog import trim_backlog
from app.services.decisions import save_decision
from app.services.locks import job_lock

log = logging.getLogger(__name__)


def summarize_pre_open(votes: list[Vote]) -> dict[str, Any]:
    valid: list[AIPreOpenVerdict] = [v.verdict for v in votes if v.valid]
    if not valid:
        return {"valid_votes": 0, "total_votes": len(votes)}
    directions = Counter(v.expected_direction for v in valid)
    gaps = Counter(v.expected_gap for v in valid)
    return {
        "valid_votes": len(valid),
        "total_votes": len(votes),
        "still_relevant_votes": sum(v.still_relevant for v in valid),
        "direction_votes": dict(directions),
        "majority_direction": directions.most_common(1)[0][0],
        "gap_votes": dict(gaps),
        "mean_confidence": round(mean(v.confidence for v in valid), 3),
        "notes": [f"{vv.voter.key}: {vv.verdict.reasoning[:160]}" for vv in votes if vv.valid][:6],
    }


class PreOpenPreparer:
    def __init__(
        self,
        *,
        settings: Settings,
        engine: AsyncEngine,
        sessionmaker: async_sessionmaker[AsyncSession],
        calendar: MarketCalendar,
        clock: Clock,
        broker: BrokerGateway,
        analysis: AnalysisGateway,
        panel: AIPanel,
    ) -> None:
        self.s = settings
        self.engine = engine
        self.sessionmaker = sessionmaker
        self.calendar = calendar
        self.clock = clock
        self.broker = broker
        self.analysis = analysis
        self.panel = panel

    async def run(self) -> dict[str, int]:
        now = self.clock.now()
        today = self.calendar.local(now).date()
        if not self.calendar.is_trading_day(today):
            return {"skipped_holiday": 1}
        due = self.calendar.at(today, self.s.deferred_run_time)
        async with job_lock(self.engine, "pre_open") as got:
            if not got:
                return {"skipped_locked": 1}
            await trim_backlog(self.sessionmaker, due=due, now=now, limit=self.s.deferred_max_stocks)
            async with self.sessionmaker() as s:
                rows = (
                    await s.execute(
                        select(AlertTicker, Alert)
                        .join(Alert, Alert.id == AlertTicker.alert_id)
                        .where(AlertTicker.status == TickerStatus.DEFERRED, AlertTicker.eligible_at <= due)
                    )
                ).all()
            groups: dict[str, list[Alert]] = defaultdict(list)
            for t, a in rows:
                if a not in groups[t.symbol]:
                    groups[t.symbol].append(a)
            log.info("pre-open: %d stock(s) with overnight news", len(groups))
            limit = asyncio.Semaphore(self.s.max_concurrent_evaluations)

            async def prepare(symbol: str, alerts: list[Alert]) -> bool:
                async with limit:
                    try:
                        with activity_context(evaluation_id=new_evaluation_id(), kind="PRE_OPEN"):
                            await self._prepare(symbol, alerts)
                        return True
                    except Exception:
                        log.exception("pre-open preparation for %s failed", symbol)
                        return False

            done = await asyncio.gather(*(prepare(symbol, alerts) for symbol, alerts in groups.items()))
            return {"stocks": len(groups), "prepared": sum(done)}

    async def _prepare(self, symbol: str, alerts: list[Alert]) -> None:
        try:
            quote, analysis = await together(
                self.broker.quote(symbol),
                self.analysis.analyze_stock(
                    symbol,
                    self.calendar.local(self.clock.now()),
                    calls=("scan_day", "signals_day", "relative_strength", "market"),
                    required=("scan_day", "signals_day"),
                ),
            )
        except GatewayError as exc:
            log.warning("pre-open data for %s unavailable: %s", symbol, exc)
            return
        snapshot = build_snapshot(symbol, quote, analysis)
        news = "\n".join(
            f"- [{(a.payload or {}).get('source_name')}] {a.title} (published {a.published_at}, "
            f"sentiment={(a.payload or {}).get('sentiment_score')}, event={(a.payload or {}).get('event_type')})"
            for a in sorted(alerts, key=lambda x: x.received_at)
        )
        system, user = render(
            "pre_open",
            self.s.prompt_version,
            exchange=self.s.exchange,
            symbol=symbol,
            now_ist=self.calendar.local(self.clock.now()).strftime("%Y-%m-%d %H:%M %A"),
            market_open=self.s.market_open.strftime("%H:%M"),
            news=news,
            market=json.dumps(snapshot.to_dict(), default=str),
        )
        votes = await self.panel.vote(system, user, AIPreOpenVerdict)
        summary = summarize_pre_open(votes)
        await save_decision(
            self.sessionmaker,
            symbol=symbol,
            kind="PRE_OPEN",
            created_at=self.clock.now(),
            prompt_version=self.s.prompt_version,
            votes=votes,
            alert_ids=[a.id for a in alerts],
            deferred=True,
            market_context=snapshot.to_dict(),
            consensus=summary,
            final_action=f"PRE_OPEN_{summary.get('majority_direction', 'NONE')}",
        )
