"""Entry pipeline.

The dispatcher claims every waiting alert-ticker whose `eligible_at` has come
(live alerts: immediately; deferred ones: at the 09:20 run; data retries: a few
minutes later), groups them per stock, and evaluates each stock once:

    filters -> quote + analysis-service (parallel, required) -> AI panel (parallel) -> consensus
    -> product choice -> risk rules + money -> order -> statuses

Outside the entry window the dispatcher only rolls overdue work forward to the
next deferred run, so nothing waits forever and nothing is skipped.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections import defaultdict
from collections.abc import Coroutine
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from typing import Any

from sqlalchemy import and_, func, select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.activity import activity_context, new_evaluation_id
from app.ai.consensus import EntryStrategy, decide_product
from app.ai.prompts import render
from app.ai.registry import AIPanel
from app.config import Settings
from app.db import as_utc
from app.gateways.analysis import AnalysisGateway, together
from app.gateways.kite import BrokerGateway, GatewayError, available_funds, crossing_price, day_change_pct, spread_pct
from app.indicators.snapshot import MarketSnapshot, build_snapshot
from app.market_calendar import Clock, MarketCalendar
from app.models import Alert, AlertTicker, Decision, JournalOutcome, Position, PositionStatus, TickerStatus
from app.risk.rules import Budget, RiskInput, check_trade
from app.schemas import AIEntryVerdict
from app.services.backlog import trim_backlog
from app.services.charges import ChargesRecorder
from app.services.decisions import save_decision, update_decision
from app.services.execution import Executor
from app.services.intake import log_stock_status, refresh_alert_status, scan_side
from app.services.journal import EvalContext, JournalRecorder
from app.services.locks import job_lock
from app.services.notifications import NotificationKind, Notifier
from app.services.runtime_settings import RuntimeSettings

log = logging.getLogger(__name__)


# ticker status -> journal outcome
_OUTCOME_OF = {
    TickerStatus.DRY_RUN: JournalOutcome.PLACED,
    TickerStatus.ORDER_PLACED: JournalOutcome.PLACED,
    TickerStatus.ORDER_FAILED: JournalOutcome.FAILED,
    TickerStatus.REJECTED_RISK: JournalOutcome.REJECTED,
    TickerStatus.NO_TRADE: JournalOutcome.NO_TRADE,
    TickerStatus.IGNORED: JournalOutcome.IGNORED,
}


@dataclass
class Item:
    ticker: AlertTicker
    alert: Alert


class RetryLater(Exception):
    """Transient problem (market data, funds, AI all down): try this stock again shortly."""


class EntryEvaluator:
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
        strategy: EntryStrategy,
        runtime: RuntimeSettings,
        executor: Executor,
        notifier: Notifier,
        charges: ChargesRecorder | None = None,
        journal: JournalRecorder | None = None,
    ) -> None:
        self.s = settings
        self.charges = charges
        self.journal = journal
        self.engine = engine
        self.sessionmaker = sessionmaker
        self.calendar = calendar
        self.clock = clock
        self.broker = broker
        self.analysis = analysis
        self.panel = panel
        self.strategy = strategy
        self.runtime = runtime
        self.executor = executor
        self.notifier = notifier
        self._sem = asyncio.Semaphore(settings.max_concurrent_evaluations)
        self._money_lock = asyncio.Lock()  # risk check + order are serialized so budgets stay correct
        self._wake = asyncio.Event()

    # ------------------------------------------------------------------ dispatcher
    def kick(self) -> None:
        self._wake.set()

    async def run_forever(self) -> None:
        while True:
            try:
                await self.dispatch()
            except Exception:
                log.exception("dispatcher cycle failed")
            try:
                await asyncio.wait_for(self._wake.wait(), self.s.dispatch_interval_seconds)
            except TimeoutError:
                pass
            self._wake.clear()

    async def dispatch(self) -> dict[str, int]:
        async with job_lock(self.engine, "dispatch") as got:
            if not got:
                return {"skipped": 1}
            now = self.clock.now()
            if not self.calendar.in_entry_window(now):
                return {"rolled_over": await self._roll_over(now)}
            await trim_backlog(self.sessionmaker, due=now, now=now, limit=self.s.deferred_max_stocks)
            groups = await self._claim(now)
            if not groups:
                return {"groups": 0}
            log.info("evaluating %d stock(s): %s", len(groups), ", ".join(groups))
            await asyncio.gather(*(self._guarded(sym, items) for sym, items in groups.items()))
            return {"groups": len(groups)}

    async def recover(self) -> int:
        """At startup: work interrupted by a crash/restart goes back to the queue."""
        now = self.clock.now()
        async with self.sessionmaker() as s, s.begin():
            rows = (await s.execute(select(AlertTicker).where(AlertTicker.status == TickerStatus.EVALUATING))).scalars().all()
            for t in rows:
                t.status, t.eligible_at, t.updated_at = TickerStatus.PENDING, now, now
                t.status_reason = "RECOVERED_AFTER_RESTART"
            await refresh_alert_status(s, [t.alert_id for t in rows])
            await log_stock_status(s, rows)
        if rows:
            log.warning("re-queued %d ticker(s) left EVALUATING by a previous run", len(rows))
        return len(rows)

    async def _roll_over(self, now: datetime) -> int:
        """Outside the entry window, overdue work moves to the next deferred run."""
        next_run = self.calendar.deferred_run_at(now)
        async with self.sessionmaker() as s, s.begin():
            rows = (
                (
                    await s.execute(
                        select(AlertTicker).where(
                            AlertTicker.status.in_(TickerStatus.WAITING),
                            AlertTicker.eligible_at.is_not(None),
                            AlertTicker.eligible_at <= now,
                        )
                    )
                )
                .scalars()
                .all()
            )
            for t in rows:
                t.status, t.eligible_at, t.deferred, t.updated_at = TickerStatus.DEFERRED, next_run, True, now
                t.status_reason = "ENTRY_WINDOW_CLOSED"
            await refresh_alert_status(s, [t.alert_id for t in rows])
            await log_stock_status(s, rows)
        if rows:
            log.info("rolled %d waiting ticker(s) to the next deferred run at %s", len(rows), next_run)
        return len(rows)

    async def _claim(self, now: datetime) -> dict[str, list[Item]]:
        async with self.sessionmaker() as s, s.begin():
            rows = (
                await s.execute(
                    select(AlertTicker, Alert)
                    .join(Alert, Alert.id == AlertTicker.alert_id)
                    .where(
                        AlertTicker.status.in_(TickerStatus.WAITING),
                        AlertTicker.eligible_at.is_not(None),
                        AlertTicker.eligible_at <= now,
                    )
                    .order_by(AlertTicker.created_at)
                    .with_for_update(of=AlertTicker, skip_locked=True)
                )
            ).all()
            groups: dict[str, list[Item]] = defaultdict(list)
            for t, a in rows:
                t.status, t.updated_at = TickerStatus.EVALUATING, now
                groups[t.symbol].append(Item(t, a))
            await refresh_alert_status(s, [a.id for _, a in rows])
            await log_stock_status(s, [t for t, _ in rows])
        # most urgent stock first
        return dict(sorted(groups.items(), key=lambda kv: -max((i.alert.urgency_score or 0) for i in kv[1])))

    async def _guarded(self, symbol: str, items: list[Item]) -> None:
        async with self._sem:
            with activity_context(evaluation_id=new_evaluation_id(), kind="ENTRY"):
                try:
                    await self.evaluate(symbol, items)
                except RetryLater as exc:
                    await self._retry(items, str(exc))
                except Exception as exc:
                    log.exception("evaluation of %s crashed", symbol)
                    await self._retry(items, f"ERROR: {type(exc).__name__}: {exc}"[:300])

    # ------------------------------------------------------------------ status helpers
    async def _finish(
        self,
        items: list[Item],
        status: str,
        reason: str | None = None,
        *,
        decision_id: int | None = None,
        position_id: int | None = None,
        ctx: EvalContext | None = None,
        stage: str | None = None,
    ) -> None:
        if not items:
            return
        if ctx is not None and self.journal is not None:
            ctx.decision_id = decision_id if decision_id is not None else ctx.decision_id
            ctx.position_id = position_id if position_id is not None else ctx.position_id
            await self.journal.record(ctx, _OUTCOME_OF.get(status, status), reason, stage=stage)
        changed: list[AlertTicker] = []
        now = self.clock.now()
        async with self.sessionmaker() as s, s.begin():
            for it in items:
                t = await s.get(AlertTicker, it.ticker.id)
                changed.append(t)
                t.status, t.status_reason, t.updated_at = status, reason, now
                t.eligible_at = None
                if decision_id is not None:
                    t.decision_id = decision_id
                if position_id is not None:
                    t.position_id = position_id
            await refresh_alert_status(s, [it.alert.id for it in items])
            await log_stock_status(s, changed)

    async def _retry(self, items: list[Item], reason: str) -> None:
        now = self.clock.now()
        changed: list[AlertTicker] = []
        exhausted: list[Item] = []
        async with self.sessionmaker() as s, s.begin():
            for it in items:
                t = await s.get(AlertTicker, it.ticker.id)
                t.retry_count = (t.retry_count or 0) + 1
                changed.append(t)
                t.status, t.status_reason, t.updated_at = TickerStatus.DATA_UNAVAILABLE, reason[:500], now
                if t.retry_count >= self.s.max_data_retries:
                    t.eligible_at = None  # final
                    exhausted.append(it)
                else:
                    t.eligible_at = now + timedelta(minutes=self.s.data_retry_minutes)
            await refresh_alert_status(s, [it.alert.id for it in items])
            await log_stock_status(s, changed)
        if exhausted and self.journal is not None:
            stage = "AI" if reason.startswith("AI_") else "RISK" if reason.startswith("FUNDS_") else "DATA"
            ctx = EvalContext(exhausted[0].ticker.symbol, exhausted, deferred=any(i.ticker.deferred for i in exhausted))
            await self.journal.record(ctx, JournalOutcome.FAILED, reason.split(":")[0].split(" ")[0], stage=stage)
        if exhausted:
            sym = exhausted[0].ticker.symbol
            await self.notifier.notify(
                NotificationKind.DATA_UNAVAILABLE,
                f"Gave up on {sym} after {self.s.max_data_retries} attempts",
                f"Last problem: {reason}. Use POST /alerts/{{id}}/reprocess to try again.",
                payload={"alert_ids": [i.alert.id for i in exhausted]},
            )

    # ------------------------------------------------------------------ evaluation
    async def evaluate(self, symbol: str, items: list[Item]) -> None:
        flags = await self.runtime.get()
        ctx = EvalContext(symbol, items, deferred=any(it.ticker.deferred for it in items), flags=flags.to_dict())
        if not flags.trading_enabled:
            return await self._finish(items, TickerStatus.REJECTED_RISK, "KILL_SWITCH", ctx=ctx)
        if not flags.intraday_enabled and not flags.delivery_enabled:
            return await self._finish(items, TickerStatus.REJECTED_RISK, "NO_PRODUCT_ENABLED", ctx=ctx)

        items = await self._filter(symbol, items, ctx)
        if not items:
            return
        ctx.items, ctx.deferred = items, any(it.ticker.deferred for it in items)

        async with self.sessionmaker() as s:
            open_pos = await s.scalar(
                select(Position.id).where(Position.symbol == symbol, Position.status.in_(PositionStatus.ACTIVE))
            )
        if open_pos:
            return await self._finish(items, TickerStatus.REJECTED_RISK, "ALREADY_IN_POSITION", ctx=ctx, stage="POSITION")

        if self.s.block_reentry_after_stop and await self._stopped_out_today(symbol):
            return await self._finish(items, TickerStatus.REJECTED_RISK, "STOPPED_OUT_TODAY", ctx=ctx, stage="POSITION")

        ctx.stage = "DATA"
        snapshot = ctx.snapshot = await self.market_snapshot(symbol)
        items = await self._drop_stale_scans(items, snapshot, ctx)
        if not items:
            return
        ctx.items, ctx.deferred = items, any(it.ticker.deferred for it in items)
        ctx.stage = "AI"
        deferred = any(it.ticker.deferred for it in items)
        alert_ids = [it.alert.id for it in items]

        allowed = [p for p, on in (("INTRADAY", flags.intraday_enabled), ("DELIVERY", flags.delivery_enabled)) if on]
        system, user = render(
            "entry",
            self.s.prompt_version,
            allowed_products=" or ".join(allowed),
            exchange=self.s.exchange,
            symbol=symbol,
            now_ist=self.calendar.local(self.clock.now()).strftime("%Y-%m-%d %H:%M %A"),
            timing_note=self._timing_note(items),
            news_count=len(items),
            news=self._news_block(items),
            pre_open=await self._pre_open_read(symbol),
            market=json.dumps(snapshot.to_dict(), default=str),
        )
        votes = ctx.votes = await self.panel.vote(system, user, AIEntryVerdict)
        context = snapshot.to_dict()
        valid = sum(v.valid for v in votes)
        if valid < self.s.consensus_min_valid_votes and (not votes or any(not v.valid and v.error for v in votes)):
            retry_decision = await save_decision(
                self.sessionmaker,
                symbol=symbol,
                kind="ENTRY",
                created_at=self.clock.now(),
                prompt_version=self.s.prompt_version,
                votes=votes,
                alert_ids=alert_ids,
                deferred=deferred,
                market_context=context,
                final_action="RETRY_AI_UNAVAILABLE",
            )
            if self.journal is not None:
                ctx.decision_id = retry_decision.id
                await self.journal.record(ctx, JournalOutcome.RETRY, "AI_UNAVAILABLE")
            if not votes:
                await self.notifier.notify(
                    NotificationKind.NO_AI_VOTERS,
                    "No AI model is available",
                    "Every configured model is missing a key, cooling down after errors, or failed discovery.",
                    severity="CRITICAL",
                    dedupe_key=f"no-ai:{self.clock.now():%Y-%m-%d-%H}",
                )
            raise RetryLater(f"AI_UNAVAILABLE ({valid} valid of {len(votes)} votes)")

        consensus = ctx.consensus = self.strategy.decide(votes)
        decision = await save_decision(
            self.sessionmaker,
            symbol=symbol,
            kind="ENTRY",
            created_at=self.clock.now(),
            prompt_version=self.s.prompt_version,
            votes=votes,
            alert_ids=alert_ids,
            deferred=deferred,
            market_context=context,
            consensus=consensus.to_dict(),
            final_action=consensus.action,
        )
        ctx.decision_id = decision.id
        if consensus.action == "NO_TRADE":
            return await self._finish(items, TickerStatus.NO_TRADE, consensus.reason, decision_id=decision.id, ctx=ctx)

        ctx.stage = "PRODUCT"
        product, product_reason = decide_product(consensus, flags.intraday_enabled, flags.delivery_enabled)
        ctx.product, ctx.product_reason = product, product_reason
        if product is None:
            await update_decision(
                self.sessionmaker, decision.id, final_action="REJECTED_RISK", risk_result={"ok": False, "reason": product_reason}
            )
            return await self._finish(items, TickerStatus.REJECTED_RISK, product_reason, decision_id=decision.id, ctx=ctx)

        async with self._money_lock:
            await self._trade(symbol, items, decision, consensus, product, product_reason, snapshot, ctx)

    async def _trade(self, symbol, items, decision, consensus, product, product_reason, snapshot, ctx) -> None:
        ctx.stage = "RISK"
        try:
            funds = available_funds(await self.broker.margins())
        except GatewayError as exc:
            raise RetryLater(f"FUNDS_UNAVAILABLE: {exc}") from exc
        # The AI takes up to a minute: judge the trade on the price now, not the one it was shown.
        try:
            quote, index = await together(self.broker.quote(symbol), self.broker.quote(self.s.market_index_symbol))
        except GatewayError as exc:
            raise RetryLater(f"QUOTE_UNAVAILABLE: {exc}") from exc
        ltp = float(quote["last_price"])
        open_count, deployed, today_pnl = await self._exposure()
        budget = ctx.budget = Budget(funds, deployed, self.s.capital_usage_pct)
        atr = snapshot.atr_intraday if product == "INTRADAY" else snapshot.atr_daily
        risk = check_trade(
            RiskInput(
                side=consensus.action,
                ltp=ltp,
                stop_loss=consensus.stop_loss,
                target=consensus.target,
                atr=atr,
                open_positions=open_count,
                max_open_positions=self.s.max_open_positions,
                today_pnl=today_pnl,
                max_daily_loss=budget.account_value * self.s.max_daily_loss_pct / 100,
                min_reward_risk=self.s.min_reward_risk,
                min_sl_atr=self.s.min_sl_atr_multiple,
                max_sl_atr=self.s.max_sl_atr_multiple,
                analysis_agreement=snapshot.agreement(consensus.action, product),
                min_analysis_agreement=self.s.min_analysis_agreement,
                index_change_pct=day_change_pct(index),
                market_direction_pct=self.s.market_direction_pct,
                traded_value_crore=snapshot.traded_value_crore,
                min_traded_value_crore=self.s.min_traded_value_crore,
                spread_pct=spread_pct(quote),
                max_spread_pct=self.s.max_spread_pct,
            ),
            budget,
        )
        ctx.risk = risk
        risk_doc = {**risk.to_dict(), "product": product, "product_reason": product_reason, "budget": budget.to_dict()}
        if not risk.ok:
            await update_decision(self.sessionmaker, decision.id, final_action="REJECTED_RISK", risk_result=risk_doc)
            if risk.money_out:
                local_day = self.calendar.local(self.clock.now()).date()
                await self.notifier.notify(
                    NotificationKind.INSUFFICIENT_FUNDS,
                    "Trading money is used up",
                    f"Skipped {consensus.action} {symbol}: available funds Rs {funds:,.0f} cannot buy one share "
                    f"at Rs {ltp:,.2f}.",
                    severity="CRITICAL",
                    payload=risk_doc,
                    dedupe_key=f"funds:{local_day}",
                )
            return await self._finish(items, TickerStatus.REJECTED_RISK, risk.reason, decision_id=decision.id, ctx=ctx)

        ctx.stage = "EXECUTION"
        dry_run = self.s.dry_run
        result = await self.executor.open_position(
            decision_id=decision.id,
            symbol=symbol,
            side=consensus.action,
            product=product,
            quantity=risk.quantity,
            stop_loss=consensus.stop_loss,
            target=consensus.target,
            time_horizon_minutes=consensus.time_horizon_minutes,
            thesis=" | ".join(consensus.reasoning),
            ltp=crossing_price(quote, consensus.action) if dry_run else ltp,
            dry_run=dry_run,
        )
        await update_decision(
            self.sessionmaker,
            decision.id,
            risk_result=risk_doc,
            final_action=f"{consensus.action}_{product}" + ("_PAPER" if dry_run else ""),
        )
        await self._finish(
            items,
            result.ticker_status,
            result.reason,
            decision_id=decision.id,
            position_id=result.position.id if result.position else None,
            ctx=ctx,
        )

    # ------------------------------------------------------------------ pieces
    async def market_snapshot(self, symbol: str) -> MarketSnapshot:
        """The quote and every analysis call run at the same time. Both are mandatory: no AI
        call and no order without them. The first failure cancels the rest."""

        async def need(work: Coroutine[Any, Any, Any], label: str) -> Any:
            try:
                return await work
            except GatewayError as exc:
                raise RetryLater(f"{label}: {exc}") from exc

        now = self.calendar.local(self.clock.now())
        quote, analysis = await together(
            need(self.broker.quote(symbol), "QUOTE_UNAVAILABLE"),
            need(self.analysis.analyze_stock(symbol, now), "INDICATORS_UNAVAILABLE"),
        )
        return build_snapshot(symbol, quote, analysis)

    async def _filter(self, symbol: str, items: list[Item], ctx: EvalContext | None = None) -> list[Item]:
        keep: list[Item] = []
        low: list[Item] = []
        dup: list[Item] = []
        since = self.clock.now() - timedelta(hours=self.s.cluster_dedup_hours)
        group_ids = [it.ticker.id for it in items]
        async with self.sessionmaker() as s:
            for it in items:
                a = it.alert
                if (a.urgency_score or 0) < self.s.min_urgency and not (a.payload or {}).get("is_breaking"):
                    low.append(it)
                    continue
                if a.cluster_id:
                    seen = await s.scalar(
                        select(func.count(AlertTicker.id))
                        .join(Alert, Alert.id == AlertTicker.alert_id)
                        .where(
                            and_(
                                Alert.cluster_id == a.cluster_id,
                                AlertTicker.symbol == symbol,
                                AlertTicker.decision_id.is_not(None),
                                AlertTicker.id.not_in(group_ids),
                                AlertTicker.updated_at >= since,
                            )
                        )
                    )
                    if seen:
                        dup.append(it)
                        continue
                keep.append(it)
        for group, reason in ((low, "LOW_URGENCY"), (dup, "DUPLICATE_CLUSTER")):
            sub_ctx = replace(ctx, items=group, stage="FILTER") if ctx and group else None
            await self._finish(group, TickerStatus.IGNORED, reason, ctx=sub_ctx)
        return keep

    async def _drop_stale_scans(self, items: list[Item], snapshot: MarketSnapshot, ctx: EvalContext) -> list[Item]:
        """A market scan that waited for this session is judged on today's data: it goes no further when
        the daily signals no longer lean its way. Without daily signals the AI panel decides."""
        stale: list[Item] = []
        for it in items:
            side = scan_side(it.alert.title) if it.ticker.deferred else None
            agree = snapshot.agreement(side, "DELIVERY") if side else None
            if agree is not None and agree < self.s.min_analysis_agreement:
                stale.append(it)
        if stale:
            await self._finish(stale, TickerStatus.NO_TRADE, "SCAN_SETUP_GONE", ctx=replace(ctx, items=stale, stage="FILTER"))
        return [it for it in items if it not in stale]

    async def _stopped_out_today(self, symbol: str) -> bool:
        since = self.calendar.start_of_local_day(self.clock.now())
        async with self.sessionmaker() as s:
            hit = await s.scalar(
                select(Position.id)
                .where(Position.symbol == symbol, Position.exit_reason == "STOP_LOSS", Position.closed_at >= since)
                .limit(1)
            )
        return hit is not None

    async def _exposure(self) -> tuple[int, float, float]:
        """(open position count, rupees deployed, today's P&L) for the current mode.
        Today's P&L = realised + unrealised - charges already recorded today."""
        paper = self.s.dry_run
        day_start = self.calendar.start_of_local_day(self.clock.now())
        async with self.sessionmaker() as s:
            active = (
                (await s.execute(select(Position).where(Position.status.in_(PositionStatus.ACTIVE), Position.is_paper == paper)))
                .scalars()
                .all()
            )
            realized = await s.scalar(
                select(func.coalesce(func.sum(Position.realized_pnl), 0.0)).where(
                    Position.is_paper == paper, Position.closed_at >= day_start
                )
            )
        deployed = sum((p.entry_price or p.last_price or 0) * p.quantity for p in active)
        unrealized = sum(p.unrealized_pnl or 0 for p in active)
        charges = await self.charges.charges_on(self.calendar.local(self.clock.now()).date(), paper) if self.charges else 0.0
        return len(active), deployed, float(realized or 0) + unrealized - charges

    async def _pre_open_read(self, symbol: str) -> str:
        since = self.calendar.start_of_local_day(self.clock.now())
        async with self.sessionmaker() as s:
            d = await s.scalar(
                select(Decision)
                .where(Decision.symbol == symbol, Decision.kind == "PRE_OPEN", Decision.created_at >= since)
                .order_by(Decision.id.desc())
                .limit(1)
            )
        return json.dumps(d.consensus, default=str) if d and d.consensus else "none"

    def _timing_note(self, items: list[Item]) -> str:
        if any(it.ticker.deferred for it in items):
            return (
                "IMPORTANT: this news arrived while the market was closed (after hours, weekend or holiday). "
                "Today's open/gap may already reflect it; judge whether any edge is left."
            )
        return "The news arrived during market hours."

    def _news_block(self, items: list[Item]) -> str:
        now = self.clock.now()
        lines = []
        for it in sorted(items, key=lambda i: as_utc(i.alert.published_at) or as_utc(i.alert.received_at)):
            p: dict[str, Any] = it.alert.payload or {}
            published = as_utc(it.alert.published_at)
            age = f"{int((now - published).total_seconds() // 60)} min ago" if published else "unknown age"
            lines.append(
                f"- [{p.get('source_name')}] {p.get('title')} ({age}; published "
                f"{self.calendar.local(published).strftime('%Y-%m-%d %H:%M') if published else '?'} IST) "
                f"event={p.get('event_type')} sentiment={p.get('sentiment_score')} urgency={p.get('urgency_score')} "
                f"breaking={p.get('is_breaking')} first_report={p.get('is_first_report')} "
                f"horizon={p.get('impact_horizon')} topics={p.get('topics')}"
                + (
                    " [scanned before this session: the readings in this headline are OLD, use the market data below]"
                    if it.ticker.deferred and scan_side(it.alert.title)
                    else ""
                )
            )
        return "\n".join(lines)
