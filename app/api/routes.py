"""Admin / monitoring API."""

from __future__ import annotations

from datetime import date, datetime, timedelta
from typing import Any

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request
from pydantic import BaseModel
from sqlalchemy import func, or_, select, union_all

from app.container import Container
from app.db import as_utc
from app.models import (
    Alert,
    AlertArchive,
    AlertTicker,
    AlertTickerArchive,
    DailySummary,
    Decision,
    DecisionArchive,
    ExitJournal,
    ExitJournalVote,
    ExitVerdict,
    JournalOutcome,
    JournalVerdict,
    JournalVote,
    Notification,
    OrderCharge,
    OrderChargeArchive,
    Position,
    PositionArchive,
    PositionStatus,
    ProviderResponse,
    ProviderResponseArchive,
    TickerStatus,
    TradeJournal,
)
from app.services.backlog import BACKLOG_LIMIT
from app.services.charges import CHARGE_FIELDS
from app.services.intake import SCAN_TITLE, log_stock_status, refresh_alert_status


def get_container(request: Request) -> Container:
    return request.app.state.container


async def require_api_key(request: Request, x_api_key: str | None = Header(default=None)) -> None:
    expected = request.app.state.container.settings.service_api_key
    if expected and x_api_key != expected:
        raise HTTPException(status_code=401, detail="invalid or missing X-API-Key")


public = APIRouter()
router = APIRouter(dependencies=[Depends(require_api_key)])


def _plain(values: Any) -> dict[str, Any]:
    out = dict(values)
    for k, v in out.items():
        if isinstance(v, datetime):
            out[k] = as_utc(v).isoformat()
        elif isinstance(v, date):
            out[k] = v.isoformat()
    return out


def _row(obj: Any) -> dict[str, Any]:
    return _plain({col.name: getattr(obj, col.name) for col in obj.__table__.columns})


async def _decisions(s: Any, ids: list[int]) -> list[dict[str, Any]]:
    """Decisions with every model's answer, from the working or the archive tables."""
    out = []
    for decisions, answers in ((Decision, ProviderResponse), (DecisionArchive, ProviderResponseArchive)):
        for d in (await s.execute(select(decisions).where(decisions.id.in_(ids)))).scalars().all():
            rows = (await s.execute(select(answers).where(answers.decision_id == d.id).order_by(answers.id))).scalars()
            out.append({**_row(d), "provider_responses": [_row(r) for r in rows]})
    return out


# ------------------------------------------------------------------ health
@public.get("/health")
async def health(c: Container = Depends(get_container)) -> dict[str, Any]:
    checks: dict[str, Any] = {}
    try:
        async with c.sessionmaker() as s:
            await s.execute(select(1))
        checks["database"] = "ok"
    except Exception as exc:
        checks["database"] = f"error: {type(exc).__name__}"
    try:
        await c.redis.ping()
        checks["redis"] = "ok"
        checks["stream_pending"] = await c.listener.pending_count()
    except Exception as exc:
        checks["redis"] = f"error: {type(exc).__name__}"
    checks["kite_connect_analysis"] = "ok" if await c.broker.health() else "unreachable"
    checks["analysis_service"] = "ok" if await c.analysis.health() else "unreachable"
    checks["ai_voters"] = len(c.panel._voters)
    checks["dry_run"] = c.settings.dry_run
    checks["trading_flags"] = (await c.runtime.get()).to_dict()
    year = c.calendar.local(c.clock.now()).year
    warnings = []
    if not c.calendar.has_holidays_for(year):
        warnings.append(f"no NSE holidays configured for {year} in {c.settings.holidays_file.name}")
    if checks["analysis_service"] != "ok":
        warnings.append("analysis-service is not answering: no stock can be evaluated")
    if not c.panel.providers:
        warnings.append("no AI provider has an API key")
    checks["warnings"] = warnings
    core_ok = checks["database"] == "ok" and checks.get("redis") == "ok"
    return {"status": "ok" if core_ok and not warnings else ("degraded" if core_ok else "unhealthy"), "checks": checks}


# ------------------------------------------------------------------ trading flags
class TradingFlagsIn(BaseModel):
    intraday_enabled: bool | None = None
    delivery_enabled: bool | None = None
    trading_enabled: bool | None = None


@router.get("/settings/trading", tags=["settings"])
async def get_trading_flags(c: Container = Depends(get_container)) -> dict[str, Any]:
    return {**(await c.runtime.get()).to_dict(), "dry_run": c.settings.dry_run}


@router.put("/settings/trading", tags=["settings"])
async def set_trading_flags(body: TradingFlagsIn, c: Container = Depends(get_container)) -> dict[str, Any]:
    """Turn intraday / delivery on or off, or flip the kill switch (`trading_enabled`).

    With both products on, the AI panel chooses per trade (SELL is always intraday)."""
    flags = await c.runtime.update(**body.model_dump())
    return {**flags.to_dict(), "dry_run": c.settings.dry_run}


@router.post("/kill-switch", tags=["settings"])
async def kill_switch(
    enabled: bool = Query(..., description="true = stop new entries"), c: Container = Depends(get_container)
) -> dict[str, Any]:
    flags = await c.runtime.update(trading_enabled=not enabled)
    return {**flags.to_dict(), "note": "exits keep running"}


# ------------------------------------------------------------------ alerts
@router.get("/alerts", tags=["alerts"])
async def list_alerts(
    status: str | None = None,
    order_placed: bool | None = None,
    symbol: str | None = None,
    day: date | None = Query(None, description="IST date the alert was received"),
    limit: int = Query(50, ge=1, le=500),
    offset: int = Query(0, ge=0),
    c: Container = Depends(get_container),
) -> dict[str, Any]:
    start = c.calendar.at(day, datetime.min.time()) if day else None

    def matching(alerts, tickers):
        """The working or the archive tables, with the same filters."""
        q = select(*[alerts.__table__.c[col.name] for col in Alert.__table__.columns if col.name != "payload"])
        if status:
            q = q.where(alerts.status == status.upper())
        if order_placed is not None:
            q = q.where(alerts.order_placed == order_placed)
        if symbol:
            q = q.where(alerts.id.in_(select(tickers.alert_id).where(tickers.symbol == symbol.upper())))
        if start:
            q = q.where(alerts.received_at >= start, alerts.received_at < start + timedelta(days=1))
        return q

    both = union_all(matching(Alert, AlertTicker), matching(AlertArchive, AlertTickerArchive)).subquery()
    async with c.sessionmaker() as s:
        total = await s.scalar(select(func.count()).select_from(both))
        page = (await s.execute(select(both).order_by(both.c.id.desc()).limit(limit).offset(offset))).mappings().all()
        ids = [a["id"] for a in page]
        tickers = []
        for model in (AlertTicker, AlertTickerArchive):
            tickers += (await s.execute(select(model).where(model.alert_id.in_(ids)))).scalars()
    by_alert: dict[int, list[dict[str, Any]]] = {}
    for t in tickers:
        by_alert.setdefault(t.alert_id, []).append(_row(t))
    items = []
    for a in page:
        items.append({**_plain(a), "ticker_statuses": by_alert.get(a["id"], [])})
    return {"total": total, "items": items}


@router.get("/scan/sent", tags=["alerts"])
async def scan_sent(c: Container = Depends(get_container)) -> dict[str, Any]:
    """Stocks a market scan already sent for today's session or a later one.

    Counted by when each alert is due to be evaluated or was last worked on, so one sent last
    evening (deferred to 09:20 today) counts for today, before and after its evaluation. The
    Market scan page and the scheduled scan use this to send each stock at most once a day,
    whichever of them sent it."""
    since = c.calendar.at(c.calendar.local(c.clock.now()).date(), datetime.min.time())
    symbols: set[str] = set()
    async with c.sessionmaker() as s:
        for alerts, tickers in ((Alert, AlertTicker), (AlertArchive, AlertTickerArchive)):
            q = (
                select(tickers.symbol)
                .join(alerts, alerts.id == tickers.alert_id)
                .where(
                    alerts.title.like(SCAN_TITLE + "%"),
                    # eligible_at is cleared once evaluated; updated_at is then the evaluation time
                    or_(tickers.eligible_at >= since, tickers.updated_at >= since),
                    # left out of the 09:20 run, so today's scan may send it again
                    func.coalesce(tickers.status_reason, "") != BACKLOG_LIMIT,
                )
            )
            symbols.update((await s.execute(q)).scalars())
    return {"since": since.isoformat(), "symbols": sorted(symbols)}


@router.get("/alerts/{alert_id}", tags=["alerts"])
async def get_alert(alert_id: int, c: Container = Depends(get_container)) -> dict[str, Any]:
    async with c.sessionmaker() as s:
        a, ticker_model = await s.get(Alert, alert_id), AlertTicker
        if a is None:
            a, ticker_model = await s.get(AlertArchive, alert_id), AlertTickerArchive
        if a is None:
            raise HTTPException(404, "alert not found")
        tickers = (await s.execute(select(ticker_model).where(ticker_model.alert_id == alert_id))).scalars().all()
        decisions = await _decisions(s, [t.decision_id for t in tickers if t.decision_id])
    return {**_row(a), "tickers": [_row(t) for t in tickers], "decisions": decisions}


@router.post("/alerts/{alert_id}/reprocess", tags=["alerts"])
async def reprocess_alert(alert_id: int, c: Container = Depends(get_container)) -> dict[str, Any]:
    """Queue this alert's stocks again (now if the entry window is open, else at the next deferred run).

    Stocks that already produced a trade (ORDER_PLACED / DRY_RUN) are left alone so the same
    news can never open a second position."""
    now = c.clock.now()
    in_window = c.calendar.in_entry_window(now)
    async with c.sessionmaker() as s, s.begin():
        tickers = (await s.execute(select(AlertTicker).where(AlertTicker.alert_id == alert_id))).scalars().all()
        if not tickers:
            raise HTTPException(404, "alert not found or has no tickers")
        queued, skipped = 0, []
        for t in tickers:
            if t.status in (TickerStatus.EVALUATING, TickerStatus.ORDER_PLACED, TickerStatus.DRY_RUN):
                skipped.append({"symbol": t.symbol, "status": t.status})
                continue
            queued += 1
            t.status = TickerStatus.PENDING if in_window else TickerStatus.DEFERRED
            t.eligible_at = now if in_window else c.calendar.deferred_run_at(now)
            t.deferred = t.deferred or not in_window
            t.retry_count, t.status_reason, t.updated_at = 0, "MANUAL_REPROCESS", now
        await refresh_alert_status(s, [alert_id])
        await log_stock_status(s, [t for t in tickers if t.status_reason == "MANUAL_REPROCESS"])
    c.evaluator.kick()
    return {
        "queued": queued,
        "skipped": skipped,
        "evaluate_at": (now if in_window else c.calendar.deferred_run_at(now)).isoformat(),
    }


@router.post("/evaluate", tags=["alerts"])
async def evaluate_payload(payload: dict[str, Any], c: Container = Depends(get_container)) -> dict[str, Any]:
    """Inject a news_signal payload by hand (testing). It follows the normal path, including DRY_RUN."""
    alert_id = await c.intake.store(payload, source="MANUAL")
    if alert_id is None:
        raise HTTPException(409, "an alert for this article_id already exists")
    c.evaluator.kick()
    return {"alert_id": alert_id}


# ------------------------------------------------------------------ decisions / positions
@router.get("/decisions/{decision_id}", tags=["decisions"])
async def get_decision(decision_id: int, c: Container = Depends(get_container)) -> dict[str, Any]:
    async with c.sessionmaker() as s:
        found = await _decisions(s, [decision_id])
    if not found:
        raise HTTPException(404, "decision not found")
    return found[0]


@router.get("/positions", tags=["positions"])
async def list_positions(
    status: str | None = Query(None, description="OPEN, CLOSED, ... or ACTIVE for everything not finished"),
    limit: int = Query(100, ge=1, le=500),
    c: Container = Depends(get_container),
) -> list[dict[str, Any]]:
    rows: list[Any] = []
    async with c.sessionmaker() as s:
        for model in (Position, PositionArchive):
            q = select(model)
            if status and status.upper() == "ACTIVE":
                q = q.where(model.status.in_(PositionStatus.ACTIVE))
            elif status:
                q = q.where(model.status == status.upper())
            rows += (await s.execute(q.order_by(model.id.desc()).limit(limit))).scalars()
    return [_row(p) for p in sorted(rows, key=lambda p: p.id, reverse=True)[:limit]]


@router.get("/positions/{position_id}", tags=["positions"])
async def get_position(position_id: int, c: Container = Depends(get_container)) -> dict[str, Any]:
    """One position (working or archived) with the charges of its entry and exit orders."""
    async with c.sessionmaker() as s:
        pos = await s.get(Position, position_id) or await s.get(PositionArchive, position_id)
        if not pos:
            raise HTTPException(404, "position not found")
        legs = []
        for model in (OrderCharge, OrderChargeArchive):
            legs += (await s.execute(select(model).where(model.position_id == position_id))).scalars().all()
    return {**_row(pos), "charges": [_row(r) for r in sorted(legs, key=lambda r: r.leg != "ENTRY")]}


@router.post("/positions/{position_id}/close", tags=["positions"])
async def close_position(position_id: int, c: Container = Depends(get_container)) -> dict[str, Any]:
    try:
        pos = await c.exits.close_now(position_id)
    except ValueError as exc:
        raise HTTPException(409, str(exc)) from exc
    if pos is None:
        raise HTTPException(404, "position not found")
    return _row(pos)


# ------------------------------------------------------------------ reports
_SUM_FIELDS = (
    "orders_executed",
    "buy_orders",
    "sell_orders",
    "orders_failed",
    "turnover",
    *CHARGE_FIELDS,
    "total_charges",
    "charges_pending",
    "charges_estimated",
    "positions_opened",
    "positions_closed",
    "winners",
    "losers",
    "gross_pnl",
    "net_pnl",
)


def _mode_filter(mode: str | None) -> str | None:
    if mode is None:
        return None
    mode = mode.upper()
    if mode not in ("LIVE", "PAPER"):
        raise HTTPException(422, "mode must be LIVE or PAPER")
    return mode


@router.get("/reports/daily", tags=["reports"])
async def daily_report(
    from_date: date | None = Query(None, description="First IST day (default: 30 days ago)"),
    to_date: date | None = Query(None, description="Last IST day (default: today)"),
    mode: str | None = Query(None, description="LIVE or PAPER (default: both)"),
    include_empty: bool = Query(False, description="Also list days with no orders"),
    c: Container = Depends(get_container),
) -> dict[str, Any]:
    """Per-day orders executed, charges (with breakdown) and P&L, plus totals for the range.

    Rebuilt by the charges job every few minutes and at 15:45; POST /reports/daily/rebuild refreshes it now."""
    today = c.calendar.local(c.clock.now()).date()
    to_date = to_date or today
    from_date = from_date or to_date - timedelta(days=30)
    if from_date > to_date:
        raise HTTPException(422, "from_date must be on or before to_date")
    mode = _mode_filter(mode)
    q = select(DailySummary).where(DailySummary.trade_date >= from_date, DailySummary.trade_date <= to_date)
    if mode:
        q = q.where(DailySummary.mode == mode)
    async with c.sessionmaker() as s:
        rows = (await s.execute(q.order_by(DailySummary.trade_date.desc(), DailySummary.mode))).scalars().all()
    if not include_empty:
        rows = [r for r in rows if r.orders_executed or r.orders_failed]
    totals: dict[str, Any] = {}
    for m in sorted({r.mode for r in rows}):
        mine = [r for r in rows if r.mode == m]
        totals[m] = {f: round(sum(getattr(r, f) or 0 for r in mine), 2) for f in _SUM_FIELDS}
        totals[m]["trading_days"] = len(mine)
    return {
        "from_date": from_date.isoformat(),
        "to_date": to_date.isoformat(),
        "days": [_row(r) for r in rows],
        "totals": totals,
    }


@router.get("/reports/daily/{trade_date}", tags=["reports"])
async def daily_detail(
    trade_date: date,
    mode: str | None = Query(None, description="LIVE or PAPER (default: both)"),
    c: Container = Depends(get_container),
) -> dict[str, Any]:
    """One day's summary and every order (transaction) executed that day with its charges."""
    mode = _mode_filter(mode)
    async with c.sessionmaker() as s:
        q = select(DailySummary).where(DailySummary.trade_date == trade_date)
        if mode:
            q = q.where(DailySummary.mode == mode)
        summaries = (await s.execute(q.order_by(DailySummary.mode))).scalars().all()
        orders = []
        for model in (OrderCharge, OrderChargeArchive):
            oq = select(model).where(model.trade_date == trade_date)
            if mode:
                oq = oq.where(model.is_paper == (mode == "PAPER"))
            orders += (await s.execute(oq)).scalars().all()
    orders.sort(key=lambda r: (r.is_paper, as_utc(r.created_at), r.id))
    return {
        "trade_date": trade_date.isoformat(),
        "summary": [_row(r) for r in summaries],
        "orders": [{**_row(r), "mode": "PAPER" if r.is_paper else "LIVE"} for r in orders],
    }


@router.post("/reports/daily/rebuild", tags=["reports"])
async def rebuild_daily(
    from_date: date | None = Query(None, description="Default: today"),
    to_date: date | None = Query(None, description="Default: from_date"),
    c: Container = Depends(get_container),
) -> dict[str, Any]:
    """Fetch any pending charges now, then recompute the summaries for the range."""
    from_date = from_date or c.calendar.local(c.clock.now()).date()
    to_date = to_date or from_date
    if from_date > to_date or (to_date - from_date).days > 366:
        raise HTTPException(422, "range must be ordered and at most a year")
    job = await c.charges.run()
    return {"charges_job": job, "summaries_rebuilt": await c.charges.rebuild_range(from_date, to_date)}


# ------------------------------------------------------------------ analysis (decision journal)
def _range(c: Container, from_date: date | None, to_date: date | None, default_days: int) -> tuple[date, date]:
    to_date = to_date or c.calendar.local(c.clock.now()).date()
    from_date = from_date or to_date - timedelta(days=default_days)
    if from_date > to_date:
        raise HTTPException(422, "from_date must be on or before to_date")
    return from_date, to_date


def _pct(part: int, whole: int) -> float | None:
    return round(part / whole * 100, 1) if whole else None


@router.get("/analysis/journal", tags=["analysis"])
async def list_journal(
    from_date: date | None = Query(None, description="Default: 7 days ago"),
    to_date: date | None = Query(None, description="Default: today"),
    symbol: str | None = None,
    outcome: str | None = Query(None, description="PLACED, REJECTED, NO_TRADE, IGNORED, FAILED, RETRY"),
    stage: str | None = Query(None, description="GATE, FILTER, POSITION, DATA, AI, PRODUCT, RISK, EXECUTION"),
    reason: str | None = Query(None, description="e.g. REWARD_RISK_TOO_LOW, NO_MAJORITY"),
    verdict: str | None = Query(None, description="GOOD_TRADE, BAD_TRADE, SAVED_LOSS, MISSED_PROFIT, ..."),
    mode: str | None = Query(None, description="LIVE or PAPER"),
    limit: int = Query(100, ge=1, le=1000),
    offset: int = Query(0, ge=0),
    c: Container = Depends(get_container),
) -> dict[str, Any]:
    """Every evaluation of a stock: what was decided, why (checks + explanation), and how it turned out."""
    start, end = _range(c, from_date, to_date, 7)
    q = select(TradeJournal).where(TradeJournal.trade_date >= start, TradeJournal.trade_date <= end)
    for col, value in (
        (TradeJournal.symbol, symbol),
        (TradeJournal.outcome, outcome),
        (TradeJournal.stage, stage),
        (TradeJournal.reason_code, reason),
        (TradeJournal.verdict, verdict),
        (TradeJournal.mode, _mode_filter(mode)),
    ):
        if value:
            q = q.where(col == value.upper())
    async with c.sessionmaker() as s:
        total = await s.scalar(select(func.count()).select_from(q.subquery()))
        rows = (await s.execute(q.order_by(TradeJournal.id.desc()).limit(limit).offset(offset))).scalars().all()
    return {"total": total, "items": [_row(r) for r in rows]}


@router.get("/analysis/journal/{journal_id}", tags=["analysis"])
async def get_journal(journal_id: int, c: Container = Depends(get_container)) -> dict[str, Any]:
    """One evaluation with each model's answer and whether it proved right."""
    async with c.sessionmaker() as s:
        row = await s.get(TradeJournal, journal_id)
        if not row:
            raise HTTPException(404, "journal entry not found")
        votes = (await s.execute(select(JournalVote).where(JournalVote.journal_id == journal_id))).scalars().all()
    return {**_row(row), "votes": [_row(v) for v in votes]}


@router.get("/analysis/summary", tags=["analysis"])
async def analysis_summary(
    from_date: date | None = Query(None, description="Default: 30 days ago"),
    to_date: date | None = Query(None, description="Default: today"),
    mode: str | None = Query(None, description="LIVE or PAPER (default: both)"),
    c: Container = Depends(get_container),
) -> dict[str, Any]:
    """How the pipeline decides and how good those decisions were in hindsight."""
    start, end = _range(c, from_date, to_date, 30)
    q = select(TradeJournal).where(TradeJournal.trade_date >= start, TradeJournal.trade_date <= end)
    if mode := _mode_filter(mode):
        q = q.where(TradeJournal.mode == mode)
    async with c.sessionmaker() as s:
        rows = (await s.execute(q)).scalars().all()
    final = [r for r in rows if r.outcome != JournalOutcome.RETRY]
    V = JournalVerdict

    reasons: dict[tuple[str, str, str], list[TradeJournal]] = {}
    for r in final:
        reasons.setdefault((r.stage, r.outcome, r.reason_code or "-"), []).append(r)
    by_reason = []
    for (stage_, outcome_, reason_), group in sorted(reasons.items(), key=lambda kv: -len(kv[1])):
        moves = [r.move_60m_pct for r in group if r.move_60m_pct is not None]
        verdicts: dict[str, int] = {}
        for r in group:
            if r.verdict:
                verdicts[r.verdict] = verdicts.get(r.verdict, 0) + 1
        by_reason.append(
            {
                "stage": stage_,
                "outcome": outcome_,
                "reason": reason_,
                "count": len(group),
                "verdicts": verdicts,
                "avg_move_60m_pct": round(sum(moves) / len(moves), 3) if moves else None,
            }
        )

    placed = [r for r in final if r.outcome == JournalOutcome.PLACED]
    closed = [r for r in placed if r.verdict in (V.GOOD_TRADE, V.BAD_TRADE)]
    wins = sum(r.verdict == V.GOOD_TRADE for r in closed)
    net = [r.trade_net_pnl if r.trade_net_pnl is not None else r.trade_gross_pnl or 0 for r in closed]
    proposals = [r for r in final if r.outcome != JournalOutcome.PLACED and r.proposed_side and r.stop_loss and r.target]
    saved = sum(r.verdict == V.SAVED_LOSS for r in proposals)
    missed = sum(r.verdict == V.MISSED_PROFIT for r in proposals)
    skips = [r for r in final if r.outcome != JournalOutcome.PLACED and r not in proposals]
    correct_skip = sum(r.verdict == V.CORRECT_SKIP for r in skips)
    missed_move = sum(r.verdict == V.MISSED_MOVE for r in skips)

    # calibration: when the panel proposed a side, how often did the market agree, by confidence
    buckets = []
    for lo in (0.5, 0.6, 0.7, 0.8, 0.9):
        group = [r for r in final if r.ai_confidence is not None and lo <= r.ai_confidence < lo + 0.1 + (lo == 0.9) * 0.01]
        hits = sum(r.verdict in (V.GOOD_TRADE, V.MISSED_PROFIT) for r in group)
        misses = sum(r.verdict in (V.BAD_TRADE, V.SAVED_LOSS) for r in group)
        buckets.append(
            {
                "confidence": f"{lo:.1f}-{lo + 0.1:.1f}",
                "decisions": len(group),
                "hits": hits,
                "misses": misses,
                "hit_rate_pct": _pct(hits, hits + misses),
            }
        )
    return {
        "from_date": start.isoformat(),
        "to_date": end.isoformat(),
        "mode": mode or "ALL",
        "evaluations": len(final),
        "ai_unavailable_retries": len(rows) - len(final),
        "outcomes_pending": sum(r.outcome_status == "PENDING" for r in final),
        "by_outcome": {o: sum(r.outcome == o for r in final) for o in sorted({r.outcome for r in final})},
        "by_reason": by_reason,
        "placed_trades": {
            "count": len(placed),
            "closed": len(closed),
            "wins": wins,
            "losses": len(closed) - wins,
            "win_rate_pct": _pct(wins, len(closed)),
            "net_pnl": round(sum(net), 2),
            "avg_net_pnl": round(sum(net) / len(net), 2) if net else None,
        },
        "not_placed_proposals": {
            "count": len(proposals),
            "saved_loss": saved,
            "missed_profit": missed,
            "neutral": sum(r.verdict == V.NEUTRAL for r in proposals),
            "rejection_right_pct": _pct(saved, saved + missed),
        },
        "skipped_without_proposal": {
            "count": len(skips),
            "correct_skip": correct_skip,
            "missed_move": missed_move,
            "skip_right_pct": _pct(correct_skip, correct_skip + missed_move),
        },
        "confidence_calibration": buckets,
    }


@router.get("/analysis/models", tags=["analysis"])
async def analysis_models(
    from_date: date | None = Query(None, description="Default: 30 days ago"),
    to_date: date | None = Query(None, description="Default: today"),
    mode: str | None = Query(None, description="LIVE or PAPER (default: both)"),
    min_confidence: float = Query(0.7, ge=0, le=1, description="Threshold for the high-confidence accuracy column"),
    decision: str = Query("entry", description="entry (trade or not) or exit (hold / tighten / exit)"),
    c: Container = Depends(get_container),
) -> list[dict[str, Any]]:
    """Per model: reliability (valid answers, errors, latency) and accuracy of its calls against the 60-min move."""
    start, end = _range(c, from_date, to_date, 30)
    decision = decision.lower()
    if decision not in ("entry", "exit"):
        raise HTTPException(422, "decision must be entry or exit")
    vote_model, row_model = (JournalVote, TradeJournal) if decision == "entry" else (ExitJournalVote, ExitJournal)
    link = JournalVote.journal_id if decision == "entry" else ExitJournalVote.exit_journal_id
    actions = ("BUY", "SELL", "NO_TRADE") if decision == "entry" else ("EXIT", "HOLD", "TIGHTEN_SL")
    q = select(vote_model).join(row_model, row_model.id == link).where(row_model.trade_date >= start, row_model.trade_date <= end)
    if mode := _mode_filter(mode):
        q = q.where(row_model.mode == mode)
    async with c.sessionmaker() as s:
        votes = (await s.execute(q)).scalars().all()
    models: dict[tuple[str, str], list[Any]] = {}
    for v in votes:
        models.setdefault((v.provider, v.model), []).append(v)
    out = []
    for (provider, model), vs in models.items():
        valid = [v for v in vs if v.valid]
        scored = [v for v in valid if v.correct is not None]
        high = [v for v in scored if (v.confidence or 0) >= min_confidence]
        latencies = [v.latency_ms for v in vs if v.latency_ms is not None]
        confs = [v.confidence for v in valid if v.confidence is not None]
        agreed = [v for v in valid if v.agreed_with_panel is not None]
        out.append(
            {
                "provider": provider,
                "model": model,
                "votes": len(vs),
                "valid_pct": _pct(len(valid), len(vs)),
                "error_pct": _pct(sum(1 for v in vs if v.error), len(vs)),
                "avg_latency_ms": round(sum(latencies) / len(latencies)) if latencies else None,
                "calls": {a: sum(v.action == a for v in valid) for a in actions},
                "avg_confidence": round(sum(confs) / len(confs), 3) if confs else None,
                "agreed_with_panel_pct": _pct(sum(v.agreed_with_panel for v in agreed), len(agreed)),
                "scored": len(scored),
                "correct": sum(v.correct for v in scored),
                "accuracy_pct": _pct(sum(v.correct for v in scored), len(scored)),
                "high_confidence_scored": len(high),
                "high_confidence_accuracy_pct": _pct(sum(v.correct for v in high), len(high)),
                "small_sample": len(scored) < 30,
            }
        )
    return sorted(out, key=lambda m: (-(m["accuracy_pct"] or -1), -m["votes"]))


@router.get("/analysis/exits/summary", tags=["analysis"])
async def exit_summary(
    from_date: date | None = Query(None, description="Default: 30 days ago"),
    to_date: date | None = Query(None, description="Default: today"),
    mode: str | None = Query(None, description="LIVE or PAPER (default: both)"),
    c: Container = Depends(get_container),
) -> dict[str, Any]:
    """How hold / tighten / exit decisions turned out, per trigger and reason (e.g. stop-loss exits that recovered)."""
    start, end = _range(c, from_date, to_date, 30)
    q = select(ExitJournal).where(ExitJournal.trade_date >= start, ExitJournal.trade_date <= end)
    if mode := _mode_filter(mode):
        q = q.where(ExitJournal.mode == mode)
    async with c.sessionmaker() as s:
        rows = (await s.execute(q)).scalars().all()
    E = ExitVerdict

    groups: dict[tuple[str, str, str], list[ExitJournal]] = {}
    for r in rows:
        groups.setdefault((r.trigger, r.action, r.reason_code or "-"), []).append(r)
    by_reason = []
    for (trigger, action, reason), group in sorted(groups.items(), key=lambda kv: -len(kv[1])):
        moves = [r.move_60m_pct for r in group if r.move_60m_pct is not None]
        verdicts: dict[str, int] = {}
        for r in group:
            if r.verdict:
                verdicts[r.verdict] = verdicts.get(r.verdict, 0) + 1
        by_reason.append(
            {
                "trigger": trigger,
                "action": action,
                "reason": reason,
                "count": len(group),
                "verdicts": verdicts,
                "avg_move_60m_after_pct": round(sum(moves) / len(moves), 3) if moves else None,
            }
        )

    def rate(good: str, bad: str, subset: list[ExitJournal]) -> dict[str, Any]:
        g, b = sum(r.verdict == good for r in subset), sum(r.verdict == bad for r in subset)
        return {
            "count": len(subset),
            good.lower(): g,
            bad.lower(): b,
            "neutral": sum(r.verdict == E.NEUTRAL for r in subset),
            "right_pct": _pct(g, g + b),
        }

    exits = [r for r in rows if r.action == "EXIT"]
    return {
        "from_date": start.isoformat(),
        "to_date": end.isoformat(),
        "mode": mode or "ALL",
        "reviews": len(rows),
        "outcomes_pending": sum(r.outcome_status == "PENDING" for r in rows),
        "by_action": {a: sum(r.action == a for r in rows) for a in ("HOLD", "TIGHTEN_SL", "EXIT")},
        "by_reason": by_reason,
        "exits": rate(E.GOOD_EXIT, E.EARLY_EXIT, exits),
        "ai_exits": rate(E.GOOD_EXIT, E.EARLY_EXIT, [r for r in exits if r.trigger == "AI"]),
        "rule_exits": rate(E.GOOD_EXIT, E.EARLY_EXIT, [r for r in exits if r.trigger == "RULE"]),
        "holds": rate(E.GOOD_HOLD, E.BAD_HOLD, [r for r in rows if r.action == "HOLD" and r.trigger == "AI"]),
        "tightens": rate(E.PROTECTED, E.STOPPED_EARLY, [r for r in rows if r.action == "TIGHTEN_SL"]),
    }


@router.get("/analysis/exits", tags=["analysis"])
async def list_exits(
    from_date: date | None = Query(None, description="Default: 7 days ago"),
    to_date: date | None = Query(None, description="Default: today"),
    position_id: int | None = None,
    symbol: str | None = None,
    action: str | None = Query(None, description="EXIT, HOLD, TIGHTEN_SL"),
    trigger: str | None = Query(None, description="RULE, AI, MANUAL, DATA"),
    reason: str | None = Query(None, description="e.g. STOP_LOSS, AI_EXIT, NO_MAJORITY_FOR_CHANGE"),
    verdict: str | None = Query(None, description="GOOD_EXIT, EARLY_EXIT, GOOD_HOLD, BAD_HOLD, PROTECTED, ..."),
    mode: str | None = Query(None, description="LIVE or PAPER"),
    limit: int = Query(100, ge=1, le=1000),
    offset: int = Query(0, ge=0),
    c: Container = Depends(get_container),
) -> dict[str, Any]:
    """Every review of an open position: hold, tighten or exit, why, and what the price did next."""
    start, end = _range(c, from_date, to_date, 7)
    q = select(ExitJournal).where(ExitJournal.trade_date >= start, ExitJournal.trade_date <= end)
    if position_id is not None:
        q = q.where(ExitJournal.position_id == position_id)
    for col, value in (
        (ExitJournal.symbol, symbol),
        (ExitJournal.action, action),
        (ExitJournal.trigger, trigger),
        (ExitJournal.reason_code, reason),
        (ExitJournal.verdict, verdict),
        (ExitJournal.mode, _mode_filter(mode)),
    ):
        if value:
            q = q.where(col == value.upper())
    async with c.sessionmaker() as s:
        total = await s.scalar(select(func.count()).select_from(q.subquery()))
        rows = (await s.execute(q.order_by(ExitJournal.id.desc()).limit(limit).offset(offset))).scalars().all()
    return {"total": total, "items": [_row(r) for r in rows]}


@router.get("/analysis/exits/{exit_id}", tags=["analysis"])
async def get_exit(exit_id: int, c: Container = Depends(get_container)) -> dict[str, Any]:
    async with c.sessionmaker() as s:
        row = await s.get(ExitJournal, exit_id)
        if not row:
            raise HTTPException(404, "exit journal entry not found")
        votes = (await s.execute(select(ExitJournalVote).where(ExitJournalVote.exit_journal_id == exit_id))).scalars().all()
    return {**_row(row), "votes": [_row(v) for v in votes]}


# ------------------------------------------------------------------ notifications / AI / jobs
@router.get("/notifications", tags=["notifications"])
async def list_notifications(
    unread_only: bool = False, limit: int = Query(50, ge=1, le=500), c: Container = Depends(get_container)
) -> list[dict[str, Any]]:
    q = select(Notification)
    if unread_only:
        q = q.where(Notification.read.is_(False))
    async with c.sessionmaker() as s:
        return [_row(n) for n in (await s.execute(q.order_by(Notification.id.desc()).limit(limit))).scalars()]


@router.post("/notifications/{notification_id}/read", tags=["notifications"])
async def mark_read(notification_id: int, c: Container = Depends(get_container)) -> dict[str, Any]:
    async with c.sessionmaker() as s, s.begin():
        n = await s.get(Notification, notification_id)
        if not n:
            raise HTTPException(404, "notification not found")
        n.read = True
    return {"id": notification_id, "read": True}


@router.get("/ai/voters", tags=["ai"])
async def ai_voters(refresh: bool = False, c: Container = Depends(get_container)) -> list[dict[str, Any]]:
    if refresh:
        await c.panel.refresh_models()
    return c.panel.status()


@router.post("/jobs/{name}/run", tags=["jobs"])
async def run_job(name: str, c: Container = Depends(get_container)) -> dict[str, Any]:
    """Run a background job now: dispatch, exits, pre_open, backfill, charges, journal, archive."""
    jobs = {
        "dispatch": c.evaluator.dispatch,
        "exits": c.exits.run,
        "pre_open": c.pre_open.run,
        "backfill": c.backfill.run,
        "charges": c.charges.run,
        "journal": c.journal.run,
        "archive": c.archiver.run,
    }
    if name not in jobs:
        raise HTTPException(404, f"unknown job; choose one of {sorted(jobs)}")
    return {"job": name, "result": await jobs[name]()}
