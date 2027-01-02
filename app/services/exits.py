"""Every EXIT_CHECK_INTERVAL_MINUTES during market hours: reconcile and review every position we opened.

Order of checks per open position:
1. fresh quote (kite-connect-analysis) + analysis (analysis-service), recorded on the decision
2. hard exits, no AI: stop loss, target, intraday square-off time, max holding time
   (these go ahead even if indicators are unavailable: getting out must not wait)
3. otherwise the AI panel votes HOLD / EXIT / TIGHTEN_SL (only with indicators)
"""

from __future__ import annotations

import asyncio
import json
import logging
from datetime import timedelta
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.activity import activity_context, new_evaluation_id
from app.ai.consensus import ExitStrategy
from app.ai.prompts import render
from app.ai.registry import AIPanel
from app.config import Settings
from app.db import as_utc, utcnow
from app.gateways.analysis import AnalysisGateway
from app.gateways.kite import BrokerGateway, GatewayError, crossing_price
from app.indicators.snapshot import build_snapshot
from app.market_calendar import Clock, MarketCalendar
from app.models import Alert, AlertTicker, Position, PositionStatus, TickerStatus
from app.schemas import AIExitVerdict
from app.services.decisions import save_decision
from app.services.execution import Executor, latest_order_state, minutes_held, pnl
from app.services.intake import log_stock_status, refresh_alert_status
from app.services.journal import JournalRecorder, exit_ai_checks, hard_exit_checks
from app.services.locks import job_lock
from app.services.notifications import NotificationKind, Notifier

log = logging.getLogger(__name__)

UNKNOWN_GRACE = timedelta(minutes=5)


class ExitManager:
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
        strategy: ExitStrategy,
        executor: Executor,
        notifier: Notifier,
        journal: JournalRecorder | None = None,
    ) -> None:
        self.s = settings
        self.journal = journal
        self.engine = engine
        self.sessionmaker = sessionmaker
        self.calendar = calendar
        self.clock = clock
        self.broker = broker
        self.analysis = analysis
        self.panel = panel
        self.strategy = strategy
        self.executor = executor
        self.notifier = notifier
        self._position_locks: dict[int, asyncio.Lock] = {}

    def _lock(self, position_id: int) -> asyncio.Lock:
        return self._position_locks.setdefault(position_id, asyncio.Lock())

    async def run(self, force: bool = False) -> dict[str, int]:
        now = self.clock.now()
        if not force and not self.calendar.is_market_open(now):
            return {"skipped_market_closed": 1}
        async with job_lock(self.engine, "exits") as got:
            if not got:
                return {"skipped_locked": 1}
            async with self.sessionmaker() as s:
                positions = (await s.execute(select(Position).where(Position.status.in_(PositionStatus.ACTIVE)))).scalars().all()
            if not positions:
                return {"positions": 0}
            broker_state = await self._broker_state(positions)
            stats = {"positions": len(positions), "closed": 0}
            for pos in positions:
                try:
                    async with self._lock(pos.id):
                        if await self._handle(pos, broker_state):
                            stats["closed"] += 1
                except Exception:
                    log.exception("exit check for position %s (%s) failed", pos.id, pos.symbol)
            return stats

    # ------------------------------------------------------------------ reconcile
    async def _broker_state(self, positions: list[Position]) -> dict[str, Any]:
        state: dict[str, Any] = {"orders": None, "positions": None, "holdings": None}
        real = [p for p in positions if not p.is_paper]
        if not real:
            return state
        if any(p.status in (PositionStatus.SUBMITTING, PositionStatus.SUBMIT_UNKNOWN, PositionStatus.EXIT_PENDING) for p in real):
            try:
                state["orders"] = await self.broker.orders()
            except GatewayError as exc:
                log.warning("order book unavailable: %s", exc)
        try:
            state["positions"] = await self.broker.positions()
            if any(p.product == "CNC" for p in real):
                state["holdings"] = await self.broker.holdings()
        except GatewayError as exc:
            log.warning("broker positions unavailable: %s", exc)
            state["positions"] = state["holdings"] = None
        return state

    @staticmethod
    def _order_by_tag(orders: list[dict[str, Any]] | None, tag: str | None) -> dict[str, Any] | None:
        if not orders or not tag:
            return None
        found = [o for o in orders if o.get("tag") == tag or tag in (o.get("tags") or [])]
        return found[-1] if found else None

    async def _handle(self, pos: Position, broker: dict[str, Any]) -> bool:
        now = self.clock.now()
        if not pos.is_paper:
            if pos.status in (PositionStatus.SUBMITTING, PositionStatus.SUBMIT_UNKNOWN):
                order = self._order_by_tag(broker["orders"], pos.entry_tag)
                if order:
                    await self.executor.update(pos, entry_order_id=str(order["order_id"]), status=PositionStatus.PENDING_FILL)
                elif broker["orders"] is not None and now - as_utc(pos.created_at) > UNKNOWN_GRACE:
                    await self.executor.update(pos, status=PositionStatus.FAILED, closed_at=now, note="order not found at broker")
                    await self._mark_tickers(pos, TickerStatus.ORDER_FAILED, "NOT_FOUND_AT_BROKER")
                    return False
                else:
                    return False
            if pos.status == PositionStatus.PENDING_FILL:
                state = latest_order_state(await self.broker.order_history(pos.entry_order_id))
                result = await self.executor.apply_entry_state(pos, state)
                if result.ticker_status == TickerStatus.ORDER_FAILED:
                    await self._mark_tickers(pos, TickerStatus.ORDER_FAILED, result.reason)
                if pos.status != PositionStatus.OPEN:
                    return False
            if pos.status == PositionStatus.EXIT_PENDING:
                return await self._reconcile_exit(pos, broker, now)
            if pos.status == PositionStatus.OPEN and pos.stop_order_id:
                await self.executor.sync_stop(pos)
                if pos.status == PositionStatus.CLOSED:
                    await self._record_broker_stop(pos, now)
                    return True
            if pos.status == PositionStatus.OPEN and self._flat_at_broker(pos, broker):
                # Cancel our stop first: left behind, it would open a new position the other way.
                if not await self.executor.release_stop(pos):
                    return pos.status == PositionStatus.CLOSED
                await self.executor.update(pos, status=PositionStatus.CLOSED_EXTERNAL, closed_at=now, exit_reason="EXTERNAL")
                await self.notifier.notify(
                    NotificationKind.CLOSED_EXTERNALLY,
                    f"{pos.symbol} was closed outside this service",
                    f"Position {pos.id} no longer exists at the broker; marked CLOSED_EXTERNAL.",
                    payload={"position_id": pos.id},
                )
                return True
        elif pos.status != PositionStatus.OPEN:
            return False
        return await self.review(pos)

    async def _reconcile_exit(self, pos: Position, broker: dict[str, Any], now) -> bool:
        if not pos.exit_order_id:
            order = self._order_by_tag(broker["orders"], pos.exit_tag)
            if order:
                await self.executor.update(pos, exit_order_id=str(order["order_id"]))
            elif broker["orders"] is not None and now - as_utc(pos.updated_at) > UNKNOWN_GRACE:
                await self.executor.update(
                    pos,
                    status=PositionStatus.OPEN,
                    exit_tag=None,
                    exit_reason=None,
                    note="exit order not found at broker; will retry",
                )
                return False
            else:
                return False
        state = latest_order_state(await self.broker.order_history(pos.exit_order_id))
        await self.executor.apply_exit_state(pos, state)
        return pos.status == PositionStatus.CLOSED

    @staticmethod
    def _flat_at_broker(pos: Position, broker: dict[str, Any]) -> bool:
        """True only when the broker clearly no longer holds this position."""
        if broker["positions"] is None:
            return False
        rows = [p for p in broker["positions"] if p.get("tradingsymbol") == pos.symbol and p.get("product") == pos.product]
        if pos.product == "MIS":
            return not rows or all(int(r.get("quantity") or 0) == 0 for r in rows)
        # CNC: shares move from positions to holdings (T+1 quantity may show as 0), so only treat the
        # stock as gone when it is absent from both lists.
        if broker["holdings"] is None:
            return False
        held = [h for h in broker["holdings"] if h.get("tradingsymbol") == pos.symbol]
        return not rows and not held

    async def _mark_tickers(self, pos: Position, status: str, reason: str | None) -> None:
        async with self.sessionmaker() as s, s.begin():
            rows = (await s.execute(select(AlertTicker).where(AlertTicker.position_id == pos.id))).scalars().all()
            for t in rows:
                t.status, t.status_reason, t.updated_at = status, reason, utcnow()
            await refresh_alert_status(s, [t.alert_id for t in rows])
            await log_stock_status(s, rows)

    # ------------------------------------------------------------------ review
    async def review(self, pos: Position, manual_reason: str | None = None) -> bool:
        """Review one OPEN position. Returns True if it was closed."""
        with activity_context(evaluation_id=new_evaluation_id(), kind="EXIT"):
            closed = await self._review(pos, manual_reason)
            await self.executor.protect(pos)  # still open without a stop order (new day, or an exit that failed)
            return closed

    async def _record_broker_stop(self, pos: Position, now) -> None:
        if self.journal:
            await self.journal.record_exit(
                pos,
                trigger="RULE",
                action="EXIT",
                reason="STOP_LOSS",
                ltp=pos.exit_price,
                held_minutes=minutes_held(pos, now),
                checks=[],
            )

    async def _review(self, pos: Position, manual_reason: str | None) -> bool:
        now = self.clock.now()
        answers = await asyncio.gather(
            self.broker.quote(pos.symbol),
            self.analysis.analyze_stock(
                pos.symbol,
                self.calendar.local(now),
                calls=("scan_15m", "signals_15m") + (("scan_day", "signals_day") if pos.product == "CNC" else ()),
                required=("scan_15m",),
                limit=self.s.analysis_exit_timeout_seconds,
            ),
            return_exceptions=True,
        )
        for problem in (x for x in answers if isinstance(x, BaseException)):
            log.warning("exit check of %s: %s", pos.symbol, problem)
        quote, analysis = (None if isinstance(x, BaseException) else x for x in answers)
        ltp = float(quote["last_price"]) if quote else pos.last_price
        if quote:
            await self.executor.update(
                pos,
                last_price=ltp,
                unrealized_pnl=pnl(pos.side, pos.entry_price, ltp, pos.quantity),
                last_checked_at=now,
            )
        snapshot = build_snapshot(pos.symbol, quote, analysis) if quote and analysis else None
        context = snapshot.to_dict() if snapshot else {"ltp": ltp, "indicators_unavailable": True}

        checks = self._hard_checks(pos, ltp, now)
        reason = manual_reason or (self._first_failed(checks) if ltp else None)
        if reason is None and quote is None and pos.product == "MIS" and self.calendar.past_square_off(now):
            reason = "SQUARE_OFF"
        if reason:
            d = await save_decision(
                self.sessionmaker,
                symbol=pos.symbol,
                kind="EXIT",
                created_at=self.clock.now(),
                prompt_version=self.s.prompt_version,
                votes=[],
                position_id=pos.id,
                market_context=context,
                final_action=f"EXIT_{reason}",
            )
            log.info("closing %s position %s: %s at ~%s", pos.symbol, pos.id, reason, ltp)
            fill = crossing_price(quote, "SELL" if pos.side == "BUY" else "BUY") if quote and pos.is_paper else ltp
            await self.executor.close_position(pos, reason, fill, decision_id=d.id)
            if self.journal:
                await self.journal.record_exit(
                    pos,
                    trigger="MANUAL" if manual_reason else "RULE",
                    action="EXIT",
                    reason=reason,
                    ltp=ltp,
                    held_minutes=minutes_held(pos, now),
                    checks=checks,
                    snapshot=snapshot,
                    decision_id=d.id,
                )
            return pos.status in (PositionStatus.CLOSED, PositionStatus.EXIT_PENDING)
        if snapshot is None:
            log.warning("no fresh indicators for %s; holding position %s until next check", pos.symbol, pos.id)
            if self.journal:
                await self.journal.record_exit(
                    pos,
                    trigger="DATA",
                    action="HOLD",
                    reason="QUOTE_UNAVAILABLE" if quote is None else "INDICATORS_UNAVAILABLE",
                    ltp=ltp,
                    held_minutes=minutes_held(pos, now),
                    checks=checks,
                )
            return False
        fill = crossing_price(quote, "SELL" if pos.side == "BUY" else "BUY") if pos.is_paper else ltp
        return await self._ai_review(pos, snapshot, ltp, fill, now, checks)

    def _hard_checks(self, pos: Position, ltp: float | None, now) -> list[dict[str, Any]]:
        days = None
        if pos.product != "MIS" and pos.opened_at:
            days = self.calendar.trading_days_between(as_utc(pos.opened_at), now)
        return hard_exit_checks(pos, ltp, minutes_held(pos, now), days, self.calendar.past_square_off(now), self.s)

    @staticmethod
    def _first_failed(checks: list[dict[str, Any]]) -> str | None:
        """The hard exit to take: the first rule (in priority order) that forces one."""
        return next((c["rule"] for c in checks if not c["passed"]), None)

    async def _ai_review(
        self, pos: Position, snapshot, ltp: float, fill: float, now, checks: list[dict[str, Any]] | None = None
    ) -> bool:
        held = minutes_held(pos, now)
        system, user = render(
            "exit",
            self.s.prompt_version,
            side=pos.side,
            quantity=pos.quantity,
            exchange=pos.exchange,
            symbol=pos.symbol,
            product=pos.product,
            entry_price=pos.entry_price,
            opened_at_ist=self.calendar.local(as_utc(pos.opened_at) or now).strftime("%Y-%m-%d %H:%M"),
            stop_loss=pos.stop_loss,
            target=pos.target,
            last_price=ltp,
            pnl=pnl(pos.side, pos.entry_price, ltp, pos.quantity),
            held=f"{int(held)} minutes",
            horizon=f"{pos.time_horizon_minutes} minutes" if pos.time_horizon_minutes else "n/a",
            now_ist=self.calendar.local(now).strftime("%Y-%m-%d %H:%M %A"),
            thesis=pos.thesis or "n/a",
            news=await self._news_since(pos),
            market=json.dumps(snapshot.to_dict(), default=str),
        )
        votes = await self.panel.vote(system, user, AIExitVerdict)
        consensus = self.strategy.decide(votes)
        action = consensus.action
        tighter = self._is_tighter(pos, consensus.new_stop_loss, ltp) if action == "TIGHTEN_SL" else None
        if action == "TIGHTEN_SL" and not tighter:
            action = "HOLD"
        old_stop = pos.stop_loss
        d = await save_decision(
            self.sessionmaker,
            symbol=pos.symbol,
            kind="EXIT",
            created_at=self.clock.now(),
            prompt_version=self.s.prompt_version,
            votes=votes,
            position_id=pos.id,
            market_context=snapshot.to_dict(),
            consensus=consensus.to_dict(),
            final_action=action,
        )
        if action == "EXIT":
            await self.executor.close_position(pos, "AI_EXIT", fill, decision_id=d.id)
        elif action == "TIGHTEN_SL":
            log.info("tightening %s SL %s -> %s", pos.symbol, pos.stop_loss, consensus.new_stop_loss)
            await self.executor.move_stop(pos, consensus.new_stop_loss)
        if self.journal:
            if action == "EXIT":
                reason = "AI_EXIT"
            elif action == "TIGHTEN_SL":
                reason = "AI_TIGHTEN"
            elif consensus.action == "TIGHTEN_SL":
                reason = "TIGHTEN_NOT_TIGHTER"
            else:
                reason = consensus.reason
            await self.journal.record_exit(
                pos,
                trigger="AI",
                action=action,
                reason=reason,
                ltp=ltp,
                held_minutes=held,
                checks=(checks or []) + exit_ai_checks(consensus, votes, self.s, tighter),
                snapshot=snapshot,
                votes=votes,
                consensus=consensus,
                new_stop_loss=consensus.new_stop_loss if action == "TIGHTEN_SL" else None,
                old_stop_loss=old_stop,
                decision_id=d.id,
            )
        return action == "EXIT" and pos.status in (PositionStatus.CLOSED, PositionStatus.EXIT_PENDING)

    @staticmethod
    def _is_tighter(pos: Position, new_sl: float | None, ltp: float) -> bool:
        if not new_sl:
            return False
        if pos.side == "BUY":
            return pos.stop_loss < new_sl < ltp
        return ltp < new_sl < pos.stop_loss

    async def _news_since(self, pos: Position) -> str:
        since = as_utc(pos.opened_at) or as_utc(pos.created_at)
        async with self.sessionmaker() as s:
            rows = (
                (
                    await s.execute(
                        select(Alert)
                        .join(AlertTicker, AlertTicker.alert_id == Alert.id)
                        .where(AlertTicker.symbol == pos.symbol, Alert.received_at >= since)
                        .order_by(Alert.received_at)
                        .limit(10)
                    )
                )
                .scalars()
                .all()
            )
        if not rows:
            return "none"
        return "\n".join(
            f"- {(a.payload or {}).get('title')} (sentiment={(a.payload or {}).get('sentiment_score')})" for a in rows
        )

    # ------------------------------------------------------------------ manual
    async def close_now(self, position_id: int) -> Position | None:
        async with self.sessionmaker() as s:
            pos = await s.get(Position, position_id)
        if pos is None:
            return None
        async with self._lock(pos.id):
            if pos.status != PositionStatus.OPEN:
                raise ValueError(f"position {pos.id} is {pos.status}, not OPEN")
            await self.review(pos, manual_reason="MANUAL")
        return pos


__all__ = ["ExitManager"]
