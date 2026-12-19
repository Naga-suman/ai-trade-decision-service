"""Decision journal: what is recorded for every outcome, hindsight scoring, and the analysis API."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta

from sqlalchemy import select

from app.models import JournalVote, TradeJournal
from app.services.journal import replay
from tests.conftest import MON_10_00_IST, alert, buy, day_path, no_trade
from tests.test_flow import open_paper_position
from tests.test_integrations import api

MONDAY = date(2026, 12, 14)
MON_14_00_IST = datetime(2026, 12, 14, 8, 30, tzinfo=UTC)
MON_15_31_IST = datetime(2026, 12, 14, 10, 1, tzinfo=UTC)


async def journal(c):
    async with c.sessionmaker() as s:
        return (await s.execute(select(TradeJournal).order_by(TradeJournal.id))).scalars().all()


async def votes(c, journal_id):
    async with c.sessionmaker() as s:
        q = select(JournalVote).where(JournalVote.journal_id == journal_id).order_by(JournalVote.id)
        return (await s.execute(q)).scalars().all()


async def evaluate(c, panel, answers, article_id=1, **alert_kw):
    panel.answers = answers
    await c.intake.store(alert(article_id, **alert_kw), source="STREAM")
    await c.evaluator.dispatch()
    return (await journal(c))[-1]


def check(row, rule):
    return next(ch for ch in row.checks if ch["rule"] == rule)


# ------------------------------------------------------------------ recording


async def test_placed_trade_records_every_factor_and_later_its_real_result(container, panel, broker, clock):
    pos = await open_paper_position(container, panel)
    (row,) = await journal(container)
    assert (row.outcome, row.stage, row.reason_code, row.mode) == ("PLACED", "EXECUTION", None, "PAPER")
    assert row.position_id == pos.id and row.decision_id and row.alert_ids
    assert (row.proposed_side, row.product, row.quantity, row.capital_used) == ("BUY", "INTRADAY", 10, 10000)
    assert (row.ltp, row.stop_loss, row.target, row.reward_risk, row.sl_atr_multiple) == (1000, 994, 1015, 2.5, 1.5)
    assert (row.votes_total, row.votes_valid, row.votes_buy, row.ai_action, row.ai_confidence) == (3, 3, 3, "BUY", 0.8)
    assert row.rsi_15m == 58.2 and row.news_titles == ["Infosys beats estimates"] and row.event_type == "earnings"
    rules = [ch["rule"] for ch in row.checks]
    assert rules[:5] == ["AI_VALID_VOTES", "AI_NEWS_VALID", "AI_MAJORITY", "AI_CONFIDENCE", "PRODUCT"]
    assert "REWARD_RISK_TOO_LOW" in rules and all(ch["passed"] for ch in row.checks)
    assert row.explanation.startswith("Placed BUY INTRADAY x10 INFY @ 1000.0 (paper); SL 994.0 / target 1015.0, R:R 2.5.")
    assert row.factors["indicators_15m"]["atr"] == 4.0 and row.factors["flags"]["intraday_enabled"] is True
    vs = await votes(container, row.id)
    assert len(vs) == 3 and all(v.agreed_with_panel and v.action == "BUY" and v.confidence == 0.8 for v in vs)

    broker.ltp = 990  # stop loss
    await container.exits.run()
    await container.charges.run()
    clock.set(MON_15_31_IST)
    stats = await container.journal.run()
    assert stats["scored"] == 1 and stats["trades_updated"] == 1
    (row,) = await journal(container)
    assert (row.trade_gross_pnl, row.trade_charges, row.trade_net_pnl) == (-100, 17.82, -117.82)
    assert row.trade_exit_reason == "STOP_LOSS" and row.verdict == "BAD_TRADE" and row.outcome_status == "DONE"


async def test_risk_rejection_keeps_all_checks_and_is_scored_as_missed_profit(container, panel, broker, clock):
    row = await evaluate(container, panel, [buy(stop_loss=994, target=1005)] * 3)  # reward 5 / risk 6
    assert (row.outcome, row.stage, row.reason_code) == ("REJECTED", "RISK", "REWARD_RISK_TOO_LOW")
    failed = check(row, "REWARD_RISK_TOO_LOW")
    assert failed == {"rule": "REWARD_RISK_TOO_LOW", "passed": False, "value": 0.83, "required": ">= 1.5"}
    assert check(row, "INSUFFICIENT_FUNDS")["passed"]  # later rules are still evaluated
    assert "REWARD_RISK_TOO_LOW was 0.83, needed >= 1.5" in row.explanation
    assert row.quantity is None and row.proposed_side == "BUY"

    container.analysis.day_candles["INFY"] = day_path(MONDAY, [(1003, 999, 1002), (1006, 1001, 1005)])
    clock.set(MON_15_31_IST)
    await container.journal.run()
    (row,) = await journal(container)
    assert (row.shadow_result, row.shadow_pnl_pct, row.verdict) == ("TARGET_FIRST", 0.5, "MISSED_PROFIT")
    assert (row.ref_price, row.move_15m_pct, row.move_60m_pct, row.max_up_pct) == (1000, 0.5, 0.5, 0.6)
    assert all(v.correct is True for v in await votes(container, row.id))  # all said BUY, price rose 0.5%


async def test_no_majority_keeps_the_proposal_and_scores_each_model(container, panel, broker, clock):
    row = await evaluate(container, panel, [buy(), no_trade(), no_trade()])
    assert (row.outcome, row.stage, row.reason_code) == ("NO_TRADE", "AI", "NO_MAJORITY")
    assert not check(row, "AI_MAJORITY")["passed"]
    assert (row.proposed_side, row.stop_loss, row.target) == ("BUY", 994, 1015)
    assert "Proposed BUY SL 994.0 / target 1015.0" in row.explanation

    container.analysis.day_candles["INFY"] = day_path(MONDAY, [(1000, 993, 995)])
    clock.set(MON_15_31_IST)
    await container.journal.run()
    (row,) = await journal(container)
    assert (row.shadow_result, row.verdict, row.move_60m_pct) == ("STOP_FIRST", "SAVED_LOSS", -0.5)
    # price fell 0.5%: the BUY call was wrong, the NO_TRADE calls (which the panel followed) were right
    assert [(v.action, v.agreed_with_panel, v.correct) for v in await votes(container, row.id)] == [
        ("BUY", False, False),
        ("NO_TRADE", True, True),
        ("NO_TRADE", True, True),
    ]


async def test_gate_and_filter_rejections_are_journaled_and_scored(container, panel, broker, clock, settings):
    await container.runtime.update(trading_enabled=False)
    gate = await evaluate(container, panel, [buy()] * 3, article_id=1)
    assert (gate.outcome, gate.stage, gate.reason_code, gate.votes_total) == ("REJECTED", "GATE", "KILL_SWITCH", 0)
    assert gate.factors["flags"]["trading_enabled"] is False

    await container.runtime.update(trading_enabled=True)
    settings.min_urgency = 0.9
    low = await evaluate(container, panel, [buy()] * 3, article_id=2, tickers=["TCS"], is_breaking=False)
    assert (low.outcome, low.stage, low.reason_code, low.symbol) == ("IGNORED", "FILTER", "LOW_URGENCY", "TCS")

    container.analysis.day_candles["INFY"] = day_path(MONDAY, [(1015, 1000, 1015)])  # +1.5%: a big move was missed
    clock.set(MON_15_31_IST)
    await container.journal.run()
    gate, low = await journal(container)
    assert gate.ref_price == 1000 and gate.verdict == "MISSED_MOVE"  # no ltp: next candle's open is the reference
    assert low.verdict == "CORRECT_SKIP" and low.move_close_pct == 0


async def test_ai_outage_is_journaled_as_retries_then_failed(container, panel, clock):
    panel.answers = [None] * 3
    await container.intake.store(alert(1), source="STREAM")
    for i in range(5):
        clock.set(MON_10_00_IST + timedelta(minutes=4 * i))
        await container.evaluator.dispatch()
    rows = await journal(container)
    assert [r.outcome for r in rows] == ["RETRY"] * 5 + ["FAILED"]
    assert (rows[-1].stage, rows[-1].reason_code) == ("AI", "AI_UNAVAILABLE")
    vs = await votes(container, rows[0].id)
    assert len(vs) == 3 and all(not v.valid and v.error == "timeout" for v in vs)


async def test_scoring_waits_for_the_close_and_gives_up_without_candles(container, panel, broker, clock, settings):
    await evaluate(container, panel, [no_trade()] * 3)
    clock.set(MON_14_00_IST)
    assert (await container.journal.run())["waiting"] == 1
    container.analysis.fail = {"candles"}
    clock.set(MON_15_31_IST)
    for _ in range(settings.journal_outcome_max_attempts):
        await container.journal.run()
    (row,) = await journal(container)
    assert row.outcome_status == "UNAVAILABLE" and row.verdict is None


def test_replay_counts_stop_first_when_both_levels_are_in_one_candle():
    start = datetime(2026, 12, 14, 4, 30, tzinfo=UTC)
    step = timedelta(minutes=5)
    candles = [(start, {"open": 1000, "high": 1020, "low": 990, "close": 1000})]
    r = replay(candles, start, step, 1000, "BUY", 994, 1015)
    assert r.shadow_result == "STOP_FIRST" and r.shadow_pnl_pct == -0.6
    r = replay(candles, start, step, 1000, "SELL", 1006, 985)
    assert r.shadow_result == "STOP_FIRST" and r.shadow_pnl_pct == -0.6
    assert replay(candles, start + step, step, 1000, "BUY", 994, 1015) is None  # nothing after the decision


# ------------------------------------------------------------------ API


async def test_analysis_endpoints(container, panel, broker, clock):
    await evaluate(container, panel, [buy(stop_loss=994, target=1005)] * 3, article_id=1)  # rejected: R:R
    await evaluate(container, panel, [buy(), no_trade(), no_trade()], article_id=2, tickers=["TCS"])  # no majority
    container.analysis.day_candles["INFY"] = day_path(MONDAY, [(1006, 1001, 1005)])  # target first
    container.analysis.day_candles["TCS"] = day_path(MONDAY, [(1000, 993, 995)])  # stop first
    clock.set(MON_15_31_IST)
    await container.journal.run()

    app, client = await api(container)
    async with app.router.lifespan_context(app), client:
        body = (await client.get("/api/v1/analysis/journal", params={"reason": "reward_risk_too_low"})).json()
        assert body["total"] == 1 and body["items"][0]["verdict"] == "MISSED_PROFIT"
        one = (await client.get(f"/api/v1/analysis/journal/{body['items'][0]['id']}")).json()
        assert len(one["votes"]) == 3 and one["checks"][0]["rule"] == "AI_VALID_VOTES"

        summary = (await client.get("/api/v1/analysis/summary")).json()
        assert summary["evaluations"] == 2 and summary["by_outcome"] == {"NO_TRADE": 1, "REJECTED": 1}
        assert summary["not_placed_proposals"] == {
            "count": 2,
            "saved_loss": 1,
            "missed_profit": 1,
            "neutral": 0,
            "rejection_right_pct": 50.0,
        }
        reasons = {r["reason"]: r for r in summary["by_reason"]}
        assert reasons["REWARD_RISK_TOO_LOW"]["verdicts"] == {"MISSED_PROFIT": 1}
        bucket = next(b for b in summary["confidence_calibration"] if b["confidence"] == "0.8-0.9")
        assert (bucket["decisions"], bucket["hits"], bucket["misses"]) == (1, 1, 0)

        models = (await client.get("/api/v1/analysis/models")).json()
        m0 = next(m for m in models if m["model"] == "m0")
        # m0 said BUY both times: right on INFY (+0.5%), wrong on TCS (-0.5%)
        assert (m0["votes"], m0["scored"], m0["correct"], m0["accuracy_pct"], m0["small_sample"]) == (2, 2, 1, 50.0, True)
        assert m0["calls"] == {"BUY": 2, "SELL": 0, "NO_TRADE": 0} and m0["valid_pct"] == 100.0
        assert (await client.post("/api/v1/jobs/journal/run")).status_code == 200
