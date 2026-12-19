"""Decision journal: why each stock was (or was not) traded, why each open position
was held, tightened or closed, and how those decisions turned out.

Recording (during evaluation)
    Every final evaluation of a stock writes one ``trade_journal`` row: the
    stage it ended at, the reason, a plain-English explanation, every check with
    its value and threshold (AI consensus, product, all risk rules), the key
    market factors, the proposed trade, and one ``journal_votes`` row per model.
    An attempt that will be retried because the AI was unavailable is journaled
    as RETRY (its votes still count for model reliability).

Scoring (journal job, after the close)
    The day's candles are replayed from the decision time:
    * moves after 15 / 60 minutes and at the close, best / worst excursion;
    * a "shadow trade" for the proposed side and levels: did the target or the
      stop loss come first (both inside one candle counts as stop first);
    * a verdict: GOOD_TRADE / BAD_TRADE for placed trades (from the real P&L,
      net of charges), SAVED_LOSS / MISSED_PROFIT / NEUTRAL for trades that were
      proposed but not placed, CORRECT_SKIP / MISSED_MOVE when no trade was
      proposed;
    * each model's vote is marked correct / wrong from the 60-minute move.
    Moves are measured on the decision day only, also for delivery trades.

Exit reviews (``exit_journal``)
    Every review of an open position (every exit check, hard rule or manual close)
    writes one row: trigger (RULE / AI / MANUAL / DATA), action (EXIT / HOLD /
    TIGHTEN_SL), reason, the position at that moment, every hard-exit rule with its
    value and limit, the AI checks, and one ``exit_journal_votes`` row per model.
    After the close, moves are measured *in the position's favour* (positive =
    good for the position) and labelled:
    * EXIT: GOOD_EXIT if the price then moved against the position by at least
      JOURNAL_FLAT_MOVE_PCT within 60 min, EARLY_EXIT if it moved in its favour;
    * HOLD: GOOD_HOLD / BAD_HOLD the same way;
    * TIGHTEN_SL: PROTECTED if the new stop was hit and the close stayed beyond it,
      STOPPED_EARLY if the price recovered past it, NEUTRAL if it was never hit.
    Votes: EXIT right if the price then went against the position, HOLD right if
    it went in its favour, TIGHTEN_SL right when the row is PROTECTED.
"""

from __future__ import annotations

import logging
from collections import Counter
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from statistics import median
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.ai.base import Vote
from app.ai.consensus import EntryConsensus
from app.config import Settings
from app.db import as_utc
from app.gateways.analysis import AnalysisGateway
from app.gateways.kite import GatewayError
from app.indicators.snapshot import MarketSnapshot
from app.market_calendar import Clock, MarketCalendar
from app.models import (
    ExitJournal,
    ExitJournalVote,
    ExitVerdict,
    JournalOutcome,
    JournalVerdict,
    JournalVote,
    Position,
    PositionArchive,
    PositionStatus,
    TradeJournal,
)
from app.risk.rules import Budget, RiskResult
from app.services.locks import job_lock

log = logging.getLogger(__name__)


# ------------------------------------------------------------------ evaluation context


@dataclass
class EvalContext:
    """Everything the evaluator learned about one stock, filled in as it goes."""

    symbol: str
    items: list[Any]  # evaluator Items (ticker + alert)
    stage: str = "GATE"
    deferred: bool = False
    flags: dict[str, Any] | None = None
    snapshot: MarketSnapshot | None = None
    votes: list[Vote] = field(default_factory=list)
    consensus: EntryConsensus | None = None
    decision_id: int | None = None
    product: str | None = None
    product_reason: str | None = None
    risk: RiskResult | None = None
    budget: Budget | None = None
    position_id: int | None = None


def _median(values: list[float | None]) -> float | None:
    vals = [float(v) for v in values if v]
    return round(median(vals), 2) if vals else None


def proposed_trade(ctx: EvalContext) -> tuple[str | None, float | None, float | None]:
    """(side, stop loss, target) the panel proposed: the consensus when it has a side,
    otherwise the most-voted side (ties -> none) with that side's median levels."""
    c = ctx.consensus
    if c and c.action in ("BUY", "SELL"):
        return c.action, c.stop_loss, c.target
    valid = [v.verdict for v in ctx.votes if v.valid]
    counts = Counter(v.action for v in valid if v.action in ("BUY", "SELL"))
    if not counts or counts.get("BUY", 0) == counts.get("SELL", 0):
        return None, None, None
    side = counts.most_common(1)[0][0]
    mine = [v for v in valid if v.action == side]
    return side, _median([v.stop_loss for v in mine]), _median([v.target for v in mine])


def ai_checks(ctx: EvalContext, s: Settings) -> list[dict[str, Any]]:
    c = ctx.consensus
    if not ctx.votes and c is None:
        return []
    valid = [v.verdict for v in ctx.votes if v.valid]
    checks = [
        {
            "rule": "AI_VALID_VOTES",
            "passed": len(valid) >= s.consensus_min_valid_votes,
            "value": f"{len(valid)} of {len(ctx.votes)}",
            "required": f">= {s.consensus_min_valid_votes}",
        }
    ]
    if c is None or len(valid) < s.consensus_min_valid_votes:
        return checks
    vetoes = sum(1 for v in valid if not v.news_valid and v.confidence >= s.consensus_veto_confidence)
    checks.append(
        {
            "rule": "AI_NEWS_VALID",
            "passed": c.reason != "NEWS_INVALID_VETO",
            "value": f"{vetoes} veto(es) of {len(valid)}",
            "required": f"< {s.consensus_veto_ratio:.0%} of valid votes call it invalid (conf >= {s.consensus_veto_confidence})",
        }
    )
    if c.reason == "NEWS_INVALID_VETO":
        return checks
    top, top_n = (Counter(v.action for v in valid).most_common(1) or [("NONE", 0)])[0]
    checks.append(
        {
            "rule": "AI_MAJORITY",
            "passed": c.reason in ("MAJORITY", "LOW_CONFIDENCE"),
            "value": f"{top} {top_n}/{len(valid)} ({c.tally})",
            "required": f"BUY or SELL by > {s.consensus_min_agree_ratio:.0%} of valid and >= {s.consensus_min_agree_votes}",
        }
    )
    if c.confidence is not None:
        checks.append(
            {
                "rule": "AI_CONFIDENCE",
                "passed": c.confidence >= s.consensus_min_confidence,
                "value": c.confidence,
                "required": f">= {s.consensus_min_confidence}",
            }
        )
    return checks


def explain(row: TradeJournal, failed: dict[str, Any] | None) -> str:
    parts: list[str] = []
    if row.outcome == JournalOutcome.PLACED:
        parts.append(
            f"Placed {row.proposed_side} {row.product} x{row.quantity} {row.symbol} @ {row.ltp}"
            f"{' (paper)' if row.mode == 'PAPER' else ''}; SL {row.stop_loss} / target {row.target}, R:R {row.reward_risk}."
        )
    else:
        parts.append(f"{row.outcome} at {row.stage}: {row.reason_code}.")
        if failed:
            parts.append(f"{failed['rule']} was {failed['value']}, needed {failed['required']}.")
    if row.votes_total:
        parts.append(
            f"AI: {row.votes_valid}/{row.votes_total} valid, BUY {row.votes_buy} / SELL {row.votes_sell} / "
            f"NO_TRADE {row.votes_no_trade}, news invalid {row.votes_news_invalid}"
            + (f", panel {row.ai_action} ({row.ai_reason}, conf {row.ai_confidence})." if row.ai_action else ".")
        )
    if row.outcome != JournalOutcome.PLACED and row.proposed_side and row.stop_loss and row.target:
        parts.append(f"Proposed {row.proposed_side} SL {row.stop_loss} / target {row.target}.")
    return " ".join(parts)


# ------------------------------------------------------------------ candle replay (pure)


def interval_minutes(interval: str) -> int:
    if interval == "minute":
        return 1
    return int(interval.removesuffix("minute"))


def parse_ts(value: Any, calendar: MarketCalendar) -> datetime:
    ts = value if isinstance(value, datetime) else datetime.fromisoformat(str(value))
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=calendar.tz)
    return ts.astimezone(UTC)


def _pct(price: float | None, ref: float) -> float | None:
    return None if price is None or not ref else round((price - ref) / ref * 100, 3)


@dataclass
class Replay:
    ref_price: float | None = None
    move_15m_pct: float | None = None
    move_60m_pct: float | None = None
    move_close_pct: float | None = None
    max_up_pct: float | None = None
    max_down_pct: float | None = None
    shadow_result: str | None = None
    shadow_pnl_pct: float | None = None


def replay(
    candles: list[tuple[datetime, dict[str, Any]]],
    decided_at: datetime,
    step: timedelta,
    ltp: float | None,
    side: str | None,
    stop_loss: float | None,
    target: float | None,
) -> Replay | None:
    """`candles`: (start time UTC, candle) for the decision day, sorted. Uses only
    candles that start at or after the decision."""
    after = [(t, c) for t, c in candles if t >= decided_at]
    if not after:
        return None
    ref = float(ltp or after[0][1]["open"])

    def price_at(when: datetime) -> float | None:
        done = [c for t, c in after if t + step <= when]
        return float(done[-1]["close"]) if done else None

    close = float(after[-1][1]["close"])
    out = Replay(
        ref_price=ref,
        move_15m_pct=_pct(price_at(decided_at + timedelta(minutes=15)), ref),
        move_60m_pct=_pct(price_at(decided_at + timedelta(minutes=60)) or close, ref),
        move_close_pct=_pct(close, ref),
        max_up_pct=_pct(max(float(c["high"]) for _, c in after), ref),
        max_down_pct=_pct(min(float(c["low"]) for _, c in after), ref),
    )
    if side in ("BUY", "SELL") and stop_loss and target:
        sign = 1 if side == "BUY" else -1
        exit_price, result = close, "NEITHER"
        for _, c in after:
            hit_stop = float(c["low"]) <= stop_loss if side == "BUY" else float(c["high"]) >= stop_loss
            hit_target = float(c["high"]) >= target if side == "BUY" else float(c["low"]) <= target
            if hit_stop:  # also when both are inside one candle: assume the worse
                exit_price, result = stop_loss, "STOP_FIRST"
                break
            if hit_target:
                exit_price, result = target, "TARGET_FIRST"
                break
        out.shadow_result = result
        out.shadow_pnl_pct = round(sign * (exit_price - ref) / ref * 100, 3)
    return out


def verdict_for(row: TradeJournal, s: Settings) -> str | None:
    if row.outcome == JournalOutcome.RETRY:
        return None
    if row.outcome == JournalOutcome.PLACED:
        pnl = row.trade_net_pnl if row.trade_net_pnl is not None else row.trade_gross_pnl
        if pnl is None:
            return None  # position still open (or closed outside this service)
        return JournalVerdict.GOOD_TRADE if pnl > 0 else JournalVerdict.BAD_TRADE
    if row.shadow_result == "TARGET_FIRST":
        return JournalVerdict.MISSED_PROFIT
    if row.shadow_result == "STOP_FIRST":
        return JournalVerdict.SAVED_LOSS
    if row.shadow_result == "NEITHER":
        return JournalVerdict.NEUTRAL
    move = row.move_60m_pct if row.move_60m_pct is not None else row.move_close_pct
    if move is None:
        return None
    return JournalVerdict.MISSED_MOVE if abs(move) >= s.journal_big_move_pct else JournalVerdict.CORRECT_SKIP


def vote_correct(action: str | None, move: float | None, s: Settings) -> bool | None:
    if action is None or move is None:
        return None
    if action == "NO_TRADE":
        return abs(move) < s.journal_big_move_pct
    signed = move if action == "BUY" else -move
    if abs(signed) < s.journal_flat_move_pct:
        return None
    return signed > 0


# ------------------------------------------------------------------ exit reviews (pure)


@dataclass
class ExitReplay:
    move_15m_pct: float | None = None
    move_60m_pct: float | None = None
    move_close_pct: float | None = None
    max_favorable_pct: float | None = None
    max_adverse_pct: float | None = None
    new_stop_hit: bool | None = None
    close: float | None = None


def replay_exit(
    candles: list[tuple[datetime, dict[str, Any]]],
    decided_at: datetime,
    step: timedelta,
    ltp: float,
    side: str,
    new_stop_loss: float | None,
) -> ExitReplay | None:
    """Moves after an exit review, signed in the position's favour (BUY: up is good)."""
    after = [(t, c) for t, c in candles if t >= decided_at]
    if not after or not ltp:
        return None
    sign = 1 if side == "BUY" else -1

    def fav(price: float | None) -> float | None:
        return None if price is None else round(sign * (price - ltp) / ltp * 100, 3)

    def price_at(when: datetime) -> float | None:
        done = [c for t, c in after if t + step <= when]
        return float(done[-1]["close"]) if done else None

    close = float(after[-1][1]["close"])
    highs = [float(c["high"]) for _, c in after]
    lows = [float(c["low"]) for _, c in after]
    best, worst = (max(highs), min(lows)) if side == "BUY" else (min(lows), max(highs))
    hit = None
    if new_stop_loss:
        hit = any(lo <= new_stop_loss for lo in lows) if side == "BUY" else any(hi >= new_stop_loss for hi in highs)
    return ExitReplay(
        move_15m_pct=fav(price_at(decided_at + timedelta(minutes=15))),
        move_60m_pct=fav(price_at(decided_at + timedelta(minutes=60)) or close),
        move_close_pct=fav(close),
        max_favorable_pct=fav(best),
        max_adverse_pct=fav(worst),
        new_stop_hit=hit,
        close=close,
    )


def exit_verdict(row: ExitJournal, close: float | None, s: Settings) -> str | None:
    if row.action == "TIGHTEN_SL":
        if not row.new_stop_hit:
            return ExitVerdict.NEUTRAL
        if close is None or row.new_stop_loss is None:
            return None
        recovered = close > row.new_stop_loss if row.side == "BUY" else close < row.new_stop_loss
        return ExitVerdict.STOPPED_EARLY if recovered else ExitVerdict.PROTECTED
    move = row.move_60m_pct
    if move is None:
        return None
    if abs(move) < s.journal_flat_move_pct:
        return ExitVerdict.NEUTRAL
    if row.action == "EXIT":
        return ExitVerdict.EARLY_EXIT if move > 0 else ExitVerdict.GOOD_EXIT
    return ExitVerdict.GOOD_HOLD if move > 0 else ExitVerdict.BAD_HOLD


def exit_vote_correct(action: str | None, row: ExitJournal, s: Settings) -> bool | None:
    if action == "TIGHTEN_SL":
        if row.verdict == ExitVerdict.PROTECTED:
            return True
        return False if row.verdict == ExitVerdict.STOPPED_EARLY else None
    move = row.move_60m_pct
    if action not in ("EXIT", "HOLD") or move is None or abs(move) < s.journal_flat_move_pct:
        return None
    return (move < 0) if action == "EXIT" else (move > 0)


def hard_exit_checks(
    pos: Position, ltp: float | None, held_minutes: float, trading_days_held: int | None, past_square_off: bool, s: Settings
) -> list[dict[str, Any]]:
    """Every hard-exit rule; ``passed`` = the rule does not force an exit. Order = priority."""
    buy = pos.side == "BUY"
    checks: list[dict[str, Any]] = []
    if ltp:
        checks.append(
            {
                "rule": "STOP_LOSS",
                "passed": (ltp > pos.stop_loss) if buy else (ltp < pos.stop_loss),
                "value": ltp,
                "required": f"{'>' if buy else '<'} stop {pos.stop_loss}",
            }
        )
        checks.append(
            {
                "rule": "TARGET",
                "passed": (ltp < pos.target) if buy else (ltp > pos.target),
                "value": ltp,
                "required": f"{'<' if buy else '>'} target {pos.target}",
            }
        )
    if pos.product == "MIS":
        checks.append(
            {
                "rule": "SQUARE_OFF",
                "passed": not past_square_off,
                "value": "past" if past_square_off else "before",
                "required": f"before {s.intraday_square_off_time.strftime('%H:%M')}",
            }
        )
        if pos.time_horizon_minutes:
            limit = pos.time_horizon_minutes * s.intraday_max_hold_factor
            checks.append(
                {
                    "rule": "TIME_LIMIT",
                    "passed": held_minutes <= limit,
                    "value": round(held_minutes),
                    "required": f"<= {round(limit)} min",
                }
            )
    elif trading_days_held is not None:
        checks.append(
            {
                "rule": "TIME_LIMIT",
                "passed": trading_days_held < s.delivery_max_hold_days,
                "value": trading_days_held,
                "required": f"< {s.delivery_max_hold_days} trading days",
            }
        )
    return checks


def exit_ai_checks(consensus: Any, votes: list[Vote], s: Settings, tighter: bool | None) -> list[dict[str, Any]]:
    if consensus is None:
        return []
    valid = [v.verdict for v in votes if v.valid]
    tally = Counter(v.action for v in valid)
    checks = [
        {
            "rule": "AI_VALID_VOTES",
            "passed": len(valid) >= s.consensus_min_valid_votes,
            "value": f"{len(valid)} of {len(votes)}",
            "required": f">= {s.consensus_min_valid_votes}",
        }
    ]
    if len(valid) < s.consensus_min_valid_votes:
        return checks
    need = f"> {s.consensus_min_agree_ratio:.0%} of valid and >= {s.consensus_min_agree_votes}"
    checks.append(
        {
            "rule": "AI_EXIT_MAJORITY",
            "passed": consensus.action == "EXIT",
            "value": f"EXIT {tally.get('EXIT', 0)}/{len(valid)}",
            "required": need,
        }
    )
    if consensus.action != "EXIT":
        n = tally.get("TIGHTEN_SL", 0) + tally.get("EXIT", 0)
        checks.append(
            {
                "rule": "AI_TIGHTEN_MAJORITY",
                "passed": consensus.action == "TIGHTEN_SL",
                "value": f"TIGHTEN_SL+EXIT {n}/{len(valid)}",
                "required": need,
            }
        )
    if consensus.action == "TIGHTEN_SL":
        checks.append(
            {
                "rule": "AI_TIGHTER_STOP",
                "passed": bool(tighter),
                "value": consensus.new_stop_loss,
                "required": "between the current stop and the price",
            }
        )
    return checks


def explain_exit(row: ExitJournal, failed: dict[str, Any] | None) -> str:
    who = {"RULE": "rule", "AI": "AI panel", "MANUAL": "manual request", "DATA": "missing data"}[row.trigger]
    parts = [f"{row.action} {row.side} {row.quantity} {row.symbol} by {who}: {row.reason_code}."]
    if row.trigger == "RULE" and failed:
        parts.append(f"{failed['rule']}: price {failed['value']}, limit {failed['required']}.")
    if row.action == "TIGHTEN_SL":
        parts.append(f"Stop {row.stop_loss} -> {row.new_stop_loss}.")
    if row.ltp is not None:
        parts.append(
            f"Price {row.ltp} vs entry {row.entry_price} ({row.pnl_pct}% for the position), held {row.held_minutes} min."
        )
    if row.votes_total:
        parts.append(
            f"AI: {row.votes_valid}/{row.votes_total} valid, EXIT {row.votes_exit} / HOLD {row.votes_hold} / "
            f"TIGHTEN_SL {row.votes_tighten}, panel {row.ai_action} ({row.ai_reason}, conf {row.ai_confidence})."
        )
    return " ".join(parts)


# ------------------------------------------------------------------ recorder + scoring job


class JournalRecorder:
    def __init__(
        self,
        settings: Settings,
        engine: AsyncEngine,
        sessionmaker: async_sessionmaker[AsyncSession],
        analysis: AnalysisGateway,
        calendar: MarketCalendar,
        clock: Clock,
    ) -> None:
        self.s = settings
        self.engine = engine
        self.sessionmaker = sessionmaker
        self.analysis = analysis
        self.calendar = calendar
        self.clock = clock

    async def record(self, ctx: EvalContext, outcome: str, reason: str | None, *, stage: str | None = None) -> int | None:
        """Never raises: a journal failure must not affect trading."""
        try:
            return await self._record(ctx, outcome, reason, stage or ctx.stage)
        except Exception:
            log.exception("journal write for %s failed", ctx.symbol)
            return None

    async def _record(self, ctx: EvalContext, outcome: str, reason: str | None, stage: str) -> int:
        now = self.clock.now()
        alerts = [it.alert for it in ctx.items]
        valid = [v.verdict for v in ctx.votes if v.valid]
        tally = Counter(v.action for v in valid)
        snap = ctx.snapshot
        derived = (snap.data.get("derived") if snap else None) or {}
        ind15 = (snap.data.get("indicators_15m") if snap else None) or {}
        side, sl, target = proposed_trade(ctx)
        risk = ctx.risk
        checks = ai_checks(ctx, self.s)
        if ctx.product or ctx.product_reason:
            checks.append(
                {"rule": "PRODUCT", "passed": ctx.product is not None, "value": ctx.product, "required": ctx.product_reason}
            )
        if risk:
            checks += risk.checks
        atr = None
        if snap:
            atr = snap.atr_daily if ctx.product == "DELIVERY" else snap.atr_intraday
        sentiments = [a.payload.get("sentiment_score") for a in alerts if isinstance(a.payload, dict)]
        sentiments = [float(x) for x in sentiments if isinstance(x, int | float)]
        quantity = risk.quantity if risk and risk.ok else None
        c = ctx.consensus
        row = TradeJournal(
            created_at=now,
            trade_date=self.calendar.local(now).date(),
            mode="PAPER" if self.s.dry_run else "LIVE",
            symbol=ctx.symbol,
            stage=stage,
            outcome=outcome,
            reason_code=(reason or "")[:64] or None,
            alert_ids=[a.id for a in alerts],
            news_titles=[(a.title or "")[:300] for a in alerts][:5],
            event_type=next((a.payload.get("event_type") for a in alerts if isinstance(a.payload, dict)), None),
            urgency_score=max((a.urgency_score or 0 for a in alerts), default=None),
            sentiment_score=round(sum(sentiments) / len(sentiments), 3) if sentiments else None,
            deferred=ctx.deferred,
            decision_id=ctx.decision_id,
            position_id=ctx.position_id,
            prompt_version=self.s.prompt_version if ctx.votes else None,
            votes_total=len(ctx.votes),
            votes_valid=len(valid),
            votes_buy=tally.get("BUY", 0),
            votes_sell=tally.get("SELL", 0),
            votes_no_trade=tally.get("NO_TRADE", 0),
            votes_news_invalid=sum(1 for v in valid if not v.news_valid),
            ai_action=c.action if c else None,
            ai_reason=c.reason if c else None,
            ai_confidence=c.confidence if c else None,
            proposed_side=side,
            product=ctx.product,
            product_reason=ctx.product_reason,
            ltp=snap.ltp if snap else None,
            stop_loss=sl,
            target=target,
            reward_risk=risk.reward_risk if risk else None,
            sl_atr_multiple=round(abs(snap.ltp - sl) / atr, 2) if snap and sl and atr else None,
            quantity=quantity,
            capital_used=round(quantity * snap.ltp, 2) if quantity and snap else None,
            rsi_15m=ind15.get("rsi"),
            atr_15m_pct=derived.get("atr_15m_pct"),
            vwap_dist_pct=derived.get("dist_from_intraday_vwap_pct"),
            change_pct=derived.get("change_pct"),
            relative_volume=derived.get("relative_volume_vs_20d"),
            checks=checks,
            factors={
                "flags": ctx.flags,
                "budget": ctx.budget.to_dict() if ctx.budget else None,
                "derived": derived or None,
                "indicators_15m": ind15 or None,
                "indicators_daily": (snap.data.get("indicators_daily") if snap else None) or None,
                "patterns_15m": (snap.data.get("patterns_15m_recent") if snap else None) or None,
                "patterns_daily": (snap.data.get("patterns_daily_recent") if snap else None) or None,
                "analysis": (snap.data.get("analysis") if snap else None) or None,
                "consensus": c.to_dict() if c else None,
            },
            outcome_status="PENDING",
            updated_at=now,
        )
        failed = next((ch for ch in checks if not ch["passed"]), None)
        row.explanation = explain(row, failed)
        async with self.sessionmaker() as s, s.begin():
            s.add(row)
            await s.flush()
            for v in ctx.votes:
                verdict = v.verdict
                s.add(
                    JournalVote(
                        journal_id=row.id,
                        provider=v.voter.provider,
                        model=v.voter.model,
                        valid=v.valid,
                        error=(v.error or "")[:500] or None,
                        latency_ms=v.latency_ms,
                        news_valid=verdict.news_valid if verdict else None,
                        action=verdict.action if verdict else None,
                        product=getattr(verdict, "product", None) if verdict else None,
                        confidence=verdict.confidence if verdict else None,
                        stop_loss=verdict.stop_loss if verdict else None,
                        target=verdict.target if verdict else None,
                        reasoning=(verdict.reasoning or "")[:1000] if verdict else None,
                        agreed_with_panel=(verdict.action == c.action) if verdict and c else None,
                    )
                )
        return row.id

    async def record_exit(
        self,
        pos: Position,
        *,
        trigger: str,
        action: str,
        reason: str | None,
        ltp: float | None,
        held_minutes: float,
        checks: list[dict[str, Any]],
        snapshot: MarketSnapshot | None = None,
        votes: list[Vote] | None = None,
        consensus: Any = None,
        new_stop_loss: float | None = None,
        old_stop_loss: float | None = None,
        decision_id: int | None = None,
    ) -> int | None:
        """Never raises: a journal failure must not affect exits."""
        try:
            return await self._record_exit(
                pos,
                trigger,
                action,
                reason,
                ltp,
                held_minutes,
                checks,
                snapshot,
                votes or [],
                consensus,
                new_stop_loss,
                old_stop_loss,
                decision_id,
            )
        except Exception:
            log.exception("exit journal write for position %s failed", pos.id)
            return None

    async def _record_exit(
        self,
        pos,
        trigger,
        action,
        reason,
        ltp,
        held_minutes,
        checks,
        snapshot,
        votes,
        consensus,
        new_stop_loss,
        old_stop_loss,
        decision_id,
    ) -> int:
        now = self.clock.now()
        valid = [v.verdict for v in votes if v.valid]
        tally = Counter(v.action for v in valid)
        derived = (snapshot.data.get("derived") if snapshot else None) or {}
        ind15 = (snapshot.data.get("indicators_15m") if snapshot else None) or {}
        sign = 1 if pos.side == "BUY" else -1
        entry = pos.entry_price
        row = ExitJournal(
            created_at=now,
            trade_date=self.calendar.local(now).date(),
            mode="PAPER" if pos.is_paper else "LIVE",
            position_id=pos.id,
            decision_id=decision_id,
            symbol=pos.symbol,
            side=pos.side,
            product=pos.product,
            quantity=pos.quantity,
            trigger=trigger,
            action=action,
            reason_code=(reason or "")[:40] or None,
            entry_price=entry,
            ltp=ltp,
            stop_loss=old_stop_loss if old_stop_loss is not None else pos.stop_loss,
            target=pos.target,
            new_stop_loss=new_stop_loss,
            unrealized_pnl=round(sign * (ltp - entry) * pos.quantity, 2) if ltp and entry else None,
            pnl_pct=round(sign * (ltp - entry) / entry * 100, 3) if ltp and entry else None,
            held_minutes=round(held_minutes),
            horizon_minutes=pos.time_horizon_minutes,
            votes_total=len(votes),
            votes_valid=len(valid),
            votes_exit=tally.get("EXIT", 0),
            votes_hold=tally.get("HOLD", 0),
            votes_tighten=tally.get("TIGHTEN_SL", 0),
            ai_action=consensus.action if consensus else None,
            ai_reason=consensus.reason if consensus else None,
            ai_confidence=consensus.confidence if consensus else None,
            rsi_15m=ind15.get("rsi"),
            vwap_dist_pct=derived.get("dist_from_intraday_vwap_pct"),
            checks=checks,
            factors={
                "derived": derived or None,
                "indicators_15m": ind15 or None,
                "indicators_daily": (snapshot.data.get("indicators_daily") if snapshot else None) or None,
                "patterns_15m": (snapshot.data.get("patterns_15m_recent") if snapshot else None) or None,
                "analysis": (snapshot.data.get("analysis") if snapshot else None) or None,
                "consensus": consensus.to_dict() if consensus else None,
                "thesis": (pos.thesis or "")[:1000] or None,
            },
            outcome_status="PENDING",
            updated_at=now,
        )
        failed = next((ch for ch in checks if not ch["passed"]), None)
        row.explanation = explain_exit(row, failed)
        async with self.sessionmaker() as s, s.begin():
            s.add(row)
            await s.flush()
            for v in votes:
                verdict = v.verdict
                s.add(
                    ExitJournalVote(
                        exit_journal_id=row.id,
                        provider=v.voter.provider,
                        model=v.voter.model,
                        valid=v.valid,
                        error=(v.error or "")[:500] or None,
                        latency_ms=v.latency_ms,
                        action=verdict.action if verdict else None,
                        confidence=verdict.confidence if verdict else None,
                        new_stop_loss=verdict.new_stop_loss if verdict else None,
                        reasoning=(verdict.reasoning or "")[:1000] if verdict else None,
                        agreed_with_panel=(verdict.action == action) if verdict else None,
                    )
                )
        return row.id

    # -------------------------------------------------------------- scoring job
    async def run(self) -> dict[str, int]:
        async with job_lock(self.engine, "journal") as got:
            if not got:
                return {"skipped_locked": 1}
            stats = {"scored": 0, "unavailable": 0, "waiting": 0, "trades_updated": 0, "exits_scored": 0}
            cache: dict[tuple[str, date], tuple[list, str | None]] = {}
            await self._score_market(stats, cache)
            await self._score_exits(stats, cache)
            await self._update_trades(stats)
            log.info("journal: %s", stats)
            return stats

    def _day_is_over(self, day: date) -> bool:
        now = self.calendar.local(self.clock.now())
        return day < now.date() or (day == now.date() and now.time() >= self.s.market_close)

    async def _day_candles(self, symbol: str, day: date, cache: dict) -> tuple[list, str | None]:
        """(sorted (start UTC, candle) list for the session, error) - fetched once per stock and day."""
        if (symbol, day) not in cache:
            try:
                raw = await self.analysis.candles(symbol, self.s.journal_outcome_interval, day)
                start, end = self.calendar.session_bounds(day)
                parsed = ((parse_ts(c["timestamp"], self.calendar), c) for c in raw)
                candles = sorted(((t, c) for t, c in parsed if start <= t < end), key=lambda tc: tc[0])
                cache[(symbol, day)] = (candles, None if candles else "no candles for the day")
            except (GatewayError, KeyError, ValueError, TypeError) as exc:
                cache[(symbol, day)] = ([], str(exc)[:300])
        return cache[(symbol, day)]

    async def _score_market(self, stats: dict[str, int], cache: dict) -> None:
        async with self.sessionmaker() as s:
            rows = (await s.execute(select(TradeJournal).where(TradeJournal.outcome_status == "PENDING"))).scalars().all()
        groups: dict[tuple[str, date], list[TradeJournal]] = {}
        for r in rows:
            if not self._day_is_over(r.trade_date):
                stats["waiting"] += 1
                continue
            groups.setdefault((r.symbol, r.trade_date), []).append(r)

        step = timedelta(minutes=interval_minutes(self.s.journal_outcome_interval))
        for (symbol, day), group in groups.items():
            candles, error = await self._day_candles(symbol, day, cache)
            await self._apply(group, candles, step, error, stats)

    async def _apply(self, group, candles, step, error, stats) -> None:
        now = self.clock.now()
        async with self.sessionmaker() as s, s.begin():
            for r in group:
                row = await s.get(TradeJournal, r.id)
                row.outcome_attempts = (row.outcome_attempts or 0) + 1
                row.updated_at = now
                result = (
                    None
                    if error
                    else replay(
                        candles,
                        as_utc(row.created_at),
                        step,
                        row.ltp,
                        row.proposed_side,
                        row.stop_loss,
                        row.target,
                    )
                )
                if result is None:
                    if row.outcome_attempts >= self.s.journal_outcome_max_attempts:
                        row.outcome_status = "UNAVAILABLE"
                        stats["unavailable"] += 1
                    continue
                for k, v in result.__dict__.items():
                    setattr(row, k, v)
                row.outcome_status, row.outcome_at = "DONE", now
                row.verdict = verdict_for(row, self.s)
                move = row.move_60m_pct if row.move_60m_pct is not None else row.move_close_pct
                for vote in (await s.execute(select(JournalVote).where(JournalVote.journal_id == row.id))).scalars():
                    vote.correct = vote_correct(vote.action, move, self.s) if vote.valid else None
                stats["scored"] += 1

    async def _score_exits(self, stats: dict[str, int], cache: dict) -> None:
        async with self.sessionmaker() as s:
            rows = (await s.execute(select(ExitJournal).where(ExitJournal.outcome_status == "PENDING"))).scalars().all()
        step = timedelta(minutes=interval_minutes(self.s.journal_outcome_interval))
        now = self.clock.now()
        for r in rows:
            if not self._day_is_over(r.trade_date):
                stats["waiting"] += 1
                continue
            candles, error = await self._day_candles(r.symbol, r.trade_date, cache)
            async with self.sessionmaker() as s, s.begin():
                row = await s.get(ExitJournal, r.id)
                row.outcome_attempts = (row.outcome_attempts or 0) + 1
                row.updated_at = now
                result = None
                if not error and row.ltp:
                    result = replay_exit(candles, as_utc(row.created_at), step, row.ltp, row.side, row.new_stop_loss)
                if result is None:
                    if row.outcome_attempts >= self.s.journal_outcome_max_attempts:
                        row.outcome_status = "UNAVAILABLE"
                        stats["unavailable"] += 1
                    continue
                for k, v in result.__dict__.items():
                    if k != "close":
                        setattr(row, k, v)
                row.outcome_status, row.outcome_at = "DONE", now
                row.verdict = exit_verdict(row, result.close, self.s)
                q = select(ExitJournalVote).where(ExitJournalVote.exit_journal_id == row.id)
                for vote in (await s.execute(q)).scalars():
                    vote.correct = exit_vote_correct(vote.action, row, self.s) if vote.valid else None
                stats["exits_scored"] += 1

    async def _update_trades(self, stats: dict[str, int]) -> None:
        """Copy the real result of placed trades once their position is finished."""
        async with self.sessionmaker() as s, s.begin():
            rows = (
                (
                    await s.execute(
                        select(TradeJournal).where(
                            TradeJournal.outcome == JournalOutcome.PLACED,
                            TradeJournal.position_id.is_not(None),
                            TradeJournal.trade_exit_reason.is_(None),
                        )
                    )
                )
                .scalars()
                .all()
            )
            for row in rows:
                pos = await s.get(Position, row.position_id) or await s.get(PositionArchive, row.position_id)
                if pos is None or pos.status not in PositionStatus.DONE:
                    continue
                if pos.status == PositionStatus.CLOSED and pos.realized_pnl is not None and pos.net_pnl is None:
                    continue  # wait for the charges job so the verdict uses net P&L
                row.trade_gross_pnl = pos.realized_pnl
                row.trade_charges = pos.charges_total
                row.trade_net_pnl = pos.net_pnl
                row.trade_exit_reason = pos.exit_reason or pos.status
                row.verdict = verdict_for(row, self.s)
                row.updated_at = self.clock.now()
                stats["trades_updated"] += 1
