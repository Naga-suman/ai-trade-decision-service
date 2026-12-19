"""Exit journal: every hold / tighten / exit review is recorded with its reasons and scored afterwards."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta

from sqlalchemy import select

from app.models import ExitJournal, ExitJournalVote
from app.services.journal import replay_exit
from tests.conftest import day_path
from tests.test_flow import open_paper_position
from tests.test_integrations import api

MONDAY = date(2026, 12, 14)
MON_15_31_IST = datetime(2026, 12, 14, 10, 1, tzinfo=UTC)


async def exits(c):
    async with c.sessionmaker() as s:
        return (await s.execute(select(ExitJournal).order_by(ExitJournal.id))).scalars().all()


async def votes(c, row_id):
    async with c.sessionmaker() as s:
        q = select(ExitJournalVote).where(ExitJournalVote.exit_journal_id == row_id).order_by(ExitJournalVote.id)
        return (await s.execute(q)).scalars().all()


def rules(row):
    return {ch["rule"]: ch["passed"] for ch in row.checks}


async def score(c, broker, clock, path):
    c.analysis.day_candles["INFY"] = day_path(MONDAY, path)
    clock.set(MON_15_31_IST)
    await c.journal.run()
    return await exits(c)


async def test_ai_hold_records_all_checks_and_is_scored(container, panel, broker, clock):
    pos = await open_paper_position(container, panel)
    broker.ltp = 1002
    panel.answers = [{"action": "HOLD", "confidence": 0.6, "reasoning": "trend intact"}] * 3
    await container.exits.run()
    (row,) = await exits(container)
    assert (row.position_id, row.trigger, row.action, row.reason_code) == (pos.id, "AI", "HOLD", "NO_MAJORITY_FOR_CHANGE")
    assert (row.ltp, row.entry_price, row.pnl_pct, row.unrealized_pnl, row.stop_loss, row.target) == (
        1002,
        1000,
        0.2,
        20,
        994,
        1015,
    )
    assert rules(row) == {
        "STOP_LOSS": True,
        "TARGET": True,
        "SQUARE_OFF": True,
        "TIME_LIMIT": True,
        "AI_VALID_VOTES": True,
        "AI_EXIT_MAJORITY": False,
        "AI_TIGHTEN_MAJORITY": False,
    }
    assert row.votes_hold == 3 and row.rsi_15m == 58.2 and row.factors["thesis"]
    assert row.explanation.startswith("HOLD BUY 10 INFY by AI panel: NO_MAJORITY_FOR_CHANGE.")

    (row,) = await score(container, broker, clock, [(1010, 1002, 1010)])  # +0.8% for the position
    assert (row.verdict, row.move_60m_pct, row.outcome_status) == ("GOOD_HOLD", 0.798, "DONE")
    assert all(v.correct is True and v.agreed_with_panel for v in await votes(container, row.id))


async def test_tighten_applied_and_refused(container, panel, broker, clock):
    await open_paper_position(container, panel)
    broker.ltp = 1008
    panel.answers = [{"action": "TIGHTEN_SL", "new_stop_loss": 990, "confidence": 0.7}] * 3  # looser: refused
    await container.exits.run()
    panel.answers = [{"action": "TIGHTEN_SL", "new_stop_loss": 1002, "confidence": 0.7}] * 3
    await container.exits.run()
    refused, tightened = await exits(container)
    assert (refused.action, refused.reason_code, refused.ai_action) == ("HOLD", "TIGHTEN_NOT_TIGHTER", "TIGHTEN_SL")
    assert rules(refused)["AI_TIGHTER_STOP"] is False
    assert (tightened.action, tightened.reason_code, tightened.stop_loss, tightened.new_stop_loss) == (
        "TIGHTEN_SL",
        "AI_TIGHTEN",
        994,
        1002,
    )
    assert "Stop 994.0 -> 1002.0." in tightened.explanation

    # price slips through the new stop and closes below it: the tighter stop protected the position
    refused, tightened = await score(container, broker, clock, [(1009, 1001, 1001), (1001, 998, 999)])
    assert (tightened.new_stop_hit, tightened.verdict) == (True, "PROTECTED")
    assert all(v.correct is True for v in await votes(container, tightened.id))
    assert refused.verdict == "BAD_HOLD"  # held at 1008, price fell 0.9%


async def test_stop_loss_exit_that_recovers_is_an_early_exit(container, panel, broker, clock):
    await open_paper_position(container, panel)
    broker.ltp = 990
    await container.exits.run()
    (row,) = await exits(container)
    assert (row.trigger, row.action, row.reason_code, row.votes_total, row.decision_id is not None) == (
        "RULE",
        "EXIT",
        "STOP_LOSS",
        0,
        True,
    )
    assert rules(row)["STOP_LOSS"] is False and rules(row)["TARGET"] is True
    assert "STOP_LOSS: price 990.0, limit > stop 994.0." in row.explanation

    (row,) = await score(container, broker, clock, [(1000, 990, 1000)])  # back to 1000 within the hour
    assert (row.verdict, row.move_60m_pct, row.max_favorable_pct) == ("EARLY_EXIT", 1.01, 1.01)


async def test_ai_exit_before_a_fall_is_a_good_exit(container, panel, broker, clock):
    await open_paper_position(container, panel)
    broker.ltp = 1005
    panel.answers = [{"action": "EXIT", "confidence": 0.8}] * 3
    await container.exits.run()
    (row,) = await exits(container)
    assert (row.trigger, row.action, row.reason_code, row.ai_confidence) == ("AI", "EXIT", "AI_EXIT", 0.8)
    assert rules(row)["AI_EXIT_MAJORITY"] is True and "AI_TIGHTEN_MAJORITY" not in rules(row)

    (row,) = await score(container, broker, clock, [(1005, 999, 1000)])
    assert (row.verdict, row.move_60m_pct) == ("GOOD_EXIT", -0.498)
    assert all(v.correct is True for v in await votes(container, row.id))


async def test_data_holds_and_manual_close_are_journaled(container, panel, broker):
    pos = await open_paper_position(container, panel)
    container.analysis.fail = {"scan_15m"}
    await container.exits.run()
    container.analysis.fail = set()
    await container.exits.close_now(pos.id)
    data, manual = await exits(container)
    assert (data.trigger, data.action, data.reason_code, data.votes_total) == ("DATA", "HOLD", "INDICATORS_UNAVAILABLE", 0)
    assert (manual.trigger, manual.action, manual.reason_code) == ("MANUAL", "EXIT", "MANUAL")


def test_replay_exit_is_signed_for_short_positions():
    start = datetime(2026, 12, 14, 4, 30, tzinfo=UTC)
    candles = [(start, {"open": 1000, "high": 1003, "low": 990, "close": 992})]
    r = replay_exit(candles, start, timedelta(minutes=5), 1000, "SELL", 1002)
    assert (r.move_close_pct, r.max_favorable_pct, r.max_adverse_pct, r.new_stop_hit) == (0.8, 1.0, -0.3, True)


async def test_exit_analysis_endpoints(container, panel, broker, clock):
    pos = await open_paper_position(container, panel)
    broker.ltp = 1002
    panel.answers = [{"action": "HOLD", "confidence": 0.6}] * 2 + [{"action": "EXIT", "confidence": 0.9}]
    await container.exits.run()
    broker.ltp = 990
    await container.exits.run()  # stop loss
    await score(container, broker, clock, [(1000, 990, 1000)])

    app, client = await api(container)
    async with app.router.lifespan_context(app), client:
        body = (await client.get("/api/v1/analysis/exits", params={"position_id": pos.id})).json()
        assert body["total"] == 2 and {i["reason_code"] for i in body["items"]} == {"NO_MAJORITY_FOR_CHANGE", "STOP_LOSS"}
        hold = next(i for i in body["items"] if i["action"] == "HOLD")
        detail = (await client.get(f"/api/v1/analysis/exits/{hold['id']}")).json()
        assert [v["action"] for v in detail["votes"]] == ["HOLD", "HOLD", "EXIT"]

        summary = (await client.get("/api/v1/analysis/exits/summary")).json()
        assert summary["reviews"] == 2 and summary["by_action"] == {"HOLD": 1, "TIGHTEN_SL": 0, "EXIT": 1}
        assert summary["rule_exits"] == {"count": 1, "good_exit": 0, "early_exit": 1, "neutral": 0, "right_pct": 0.0}
        assert summary["holds"]["good_hold"] == 0 and summary["holds"]["count"] == 1  # held at 1002, close 1000: flat

        models = (await client.get("/api/v1/analysis/models", params={"decision": "exit"})).json()
        m2 = next(m for m in models if m["model"] == "m2")
        assert m2["calls"] == {"EXIT": 1, "HOLD": 0, "TIGHTEN_SL": 0} and m2["votes"] == 1
        assert (await client.get("/api/v1/analysis/models", params={"decision": "x"})).status_code == 422
