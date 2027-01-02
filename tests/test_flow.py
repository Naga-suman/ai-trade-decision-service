"""End-to-end flows on SQLite with fake broker / AI: intake -> evaluation -> order -> exits -> archive."""

from __future__ import annotations

from datetime import timedelta

from sqlalchemy import func, select

from app.models import (
    Alert,
    AlertArchive,
    AlertStatus,
    AlertTicker,
    Decision,
    DecisionArchive,
    Notification,
    Position,
    PositionStatus,
    ProviderResponse,
    ProviderResponseArchive,
    TickerStatus,
)
from tests.conftest import (
    FRI_20_00_IST,
    MON_09_00_IST,
    MON_09_21_IST,
    MON_10_00_IST,
    MON_15_16_IST,
    alert,
    buy,
    no_trade,
    signals,
)


async def tickers(c, alert_id=None):
    async with c.sessionmaker() as s:
        q = select(AlertTicker)
        if alert_id:
            q = q.where(AlertTicker.alert_id == alert_id)
        return (await s.execute(q.order_by(AlertTicker.id))).scalars().all()


async def get(c, model, id_):
    async with c.sessionmaker() as s:
        return await s.get(model, id_)


async def all_rows(c, model):
    async with c.sessionmaker() as s:
        return (await s.execute(select(model).order_by(model.id))).scalars().all()


# ------------------------------------------------------------------ intake


async def test_live_alert_is_pending_and_duplicate_ignored(container):
    aid = await container.intake.store(alert(1), source="STREAM")
    assert await container.intake.store(alert(1), source="BACKFILL") is None
    (t,) = await tickers(container, aid)
    assert t.status == TickerStatus.PENDING and not t.deferred
    assert (await get(container, Alert, aid)).status == AlertStatus.PROCESSING


async def test_off_hours_alert_is_stored_and_deferred_to_monday(container, clock):
    clock.set(FRI_20_00_IST)
    aid = await container.intake.store(alert(2, tickers=["INFY", "TCS"]), source="STREAM")
    ts = await tickers(container, aid)
    assert [t.status for t in ts] == [TickerStatus.DEFERRED] * 2
    assert (
        container.calendar.local(ts[0].eligible_at.replace(tzinfo=None).replace(tzinfo=MON_09_21_IST.tzinfo)).strftime("%a %H:%M")
        == "Mon 09:20"
    )
    assert (await get(container, Alert, aid)).status == AlertStatus.DEFERRED


async def test_broken_and_empty_alerts_are_still_stored(container):
    a1 = await container.intake.store(alert(3, tickers=[]), source="STREAM")
    a2 = await container.intake.store({"article_id": 4, "tickers": "not-a-list"}, source="STREAM")
    assert (await get(container, Alert, a1)).outcome_summary == "NO_TICKERS"
    a2_row = await get(container, Alert, a2)
    assert a2_row.status == AlertStatus.COMPLETED and a2_row.outcome_summary.startswith("INVALID_PAYLOAD")


# ------------------------------------------------------------------ entry evaluation


async def test_live_alert_places_paper_trade(container, panel, broker):
    panel.answers = [buy(), buy(0.7), no_trade()]
    aid = await container.intake.store(alert(10), source="STREAM")
    await container.evaluator.dispatch()

    (t,) = await tickers(container, aid)
    assert t.status == TickerStatus.DRY_RUN and t.decision_id and t.position_id
    a = await get(container, Alert, aid)
    assert a.status == AlertStatus.COMPLETED and "INFY: DRY_RUN" in a.outcome_summary
    pos = await get(container, Position, t.position_id)
    # 10% of 1,00,000 available = 10,000 per trade -> 10 shares at 1000
    assert pos.is_paper and pos.status == PositionStatus.OPEN and pos.quantity == 10 and pos.product == "MIS"
    assert broker.orders_placed == []  # dry run never sends orders
    d = await get(container, Decision, t.decision_id)
    assert d.final_action == "BUY_INTRADAY_PAPER" and d.market_context["indicators_15m"]["rsi"] == 58.2
    async with container.sessionmaker() as s:
        assert await s.scalar(select(func.count(ProviderResponse.id))) == 3
    system, user = panel.calls[0]
    assert "Infosys beats estimates" in user and "indicators_15m" in user


async def test_real_order_is_sent_with_tag_and_fill_price(container, panel, broker, settings):
    settings.dry_run = False
    panel.answers = [buy(), buy(), buy()]
    aid = await container.intake.store(alert(11), source="STREAM")
    await container.evaluator.dispatch()
    (t,) = await tickers(container, aid)
    assert t.status == TickerStatus.ORDER_PLACED
    order, stop = broker.orders_placed
    assert (stop["order_type"], stop["transaction_type"], stop["trigger_price"]) == ("SL-M", "SELL", 994)
    assert order["tag"] == f"aitd{t.decision_id}" and order["product"] == "MIS" and order["quantity"] == 10
    pos = await get(container, Position, t.position_id)
    assert pos.status == PositionStatus.OPEN and pos.entry_order_id == "OID1" and pos.entry_price == 1000
    assert (await get(container, Alert, aid)).order_placed is True


async def test_rejected_order_marks_failed_and_notifies(container, panel, broker, settings):
    settings.dry_run = False
    broker.order_status = "REJECTED"
    panel.answers = [buy(), buy(), buy()]
    aid = await container.intake.store(alert(12), source="STREAM")
    await container.evaluator.dispatch()
    (t,) = await tickers(container, aid)
    assert t.status == TickerStatus.ORDER_FAILED
    assert (await get(container, Position, t.position_id)).status == PositionStatus.FAILED
    assert any(n.kind == "ORDER_FAILED" for n in await all_rows(container, Notification))


async def test_no_consensus_means_no_trade(container, panel):
    panel.answers = [buy(), no_trade(), no_trade()]
    aid = await container.intake.store(alert(13), source="STREAM")
    await container.evaluator.dispatch()
    (t,) = await tickers(container, aid)
    assert t.status == TickerStatus.NO_TRADE and t.status_reason == "NO_MAJORITY"


async def test_money_out_rejects_and_notifies_once(container, panel, broker):
    broker.funds = 500  # cannot buy one share at 1000
    panel.answers = [buy(), buy(), buy()]
    for i in (14, 15):
        await container.intake.store(alert(i, tickers=["INFY" if i == 14 else "TCS"]), source="STREAM")
    await container.evaluator.dispatch()
    ts = await tickers(container)
    assert {(t.status, t.status_reason) for t in ts} == {(TickerStatus.REJECTED_RISK, "INSUFFICIENT_FUNDS")}
    funds_notes = [n for n in await all_rows(container, Notification) if n.kind == "INSUFFICIENT_FUNDS"]
    assert len(funds_notes) == 1 and funds_notes[0].severity == "CRITICAL"


async def test_indicators_required_retry_then_give_up(container, panel, broker, clock, settings):
    container.analysis.fail = {"scan_15m"}
    panel.answers = [buy(), buy(), buy()]
    aid = await container.intake.store(alert(16), source="STREAM")
    await container.evaluator.dispatch()
    (t,) = await tickers(container, aid)
    assert t.status == TickerStatus.DATA_UNAVAILABLE and t.retry_count == 1 and t.eligible_at is not None
    assert panel.calls == []  # never asked the AI without indicators
    for _ in range(settings.max_data_retries):
        clock.set(clock.now() + timedelta(minutes=settings.data_retry_minutes + 1))
        await container.evaluator.dispatch()
    (t,) = await tickers(container, aid)
    assert t.status == TickerStatus.DATA_UNAVAILABLE and t.eligible_at is None
    assert (await get(container, Alert, aid)).status == AlertStatus.COMPLETED
    assert any(n.kind == "DATA_UNAVAILABLE" for n in await all_rows(container, Notification))


async def test_ai_outage_is_retried_not_dropped(container, panel):
    panel.answers = [None, None, None]
    aid = await container.intake.store(alert(17), source="STREAM")
    await container.evaluator.dispatch()
    (t,) = await tickers(container, aid)
    assert t.status == TickerStatus.DATA_UNAVAILABLE and t.status_reason.startswith("AI_UNAVAILABLE")


async def test_flags_kill_switch_and_delivery(container, panel):
    await container.runtime.update(trading_enabled=False)
    aid = await container.intake.store(alert(18), source="STREAM")
    await container.evaluator.dispatch()
    assert (await tickers(container, aid))[0].status_reason == "KILL_SWITCH"

    await container.runtime.update(trading_enabled=True, intraday_enabled=True, delivery_enabled=True)
    panel.answers = [buy(product="DELIVERY", stop_loss=990, target=1020)] * 3
    aid = await container.intake.store(alert(19, tickers=["TCS"]), source="STREAM")
    await container.evaluator.dispatch()
    (t,) = await tickers(container, aid)
    pos = await get(container, Position, t.position_id)
    assert t.status == TickerStatus.DRY_RUN and pos.product == "CNC"
    assert "INTRADAY or DELIVERY" in panel.calls[-1][0]


async def test_same_story_from_second_publisher_is_ignored(container, panel):
    panel.answers = [no_trade()] * 3
    await container.intake.store(alert(20, cluster_id="story"), source="STREAM")
    await container.evaluator.dispatch()
    aid = await container.intake.store(alert(21, cluster_id="story"), source="STREAM")
    await container.evaluator.dispatch()
    (t,) = await tickers(container, aid)
    assert t.status == TickerStatus.IGNORED and t.status_reason == "DUPLICATE_CLUSTER"


async def test_several_alerts_same_stock_make_one_decision(container, panel):
    panel.answers = [buy()] * 3
    a1 = await container.intake.store(alert(22), source="STREAM")
    a2 = await container.intake.store(alert(23), source="STREAM")
    await container.evaluator.dispatch()
    t1, t2 = (await tickers(container, a1))[0], (await tickers(container, a2))[0]
    assert t1.decision_id == t2.decision_id and t1.status == t2.status == TickerStatus.DRY_RUN
    assert len(panel.calls) == 1 and len(await all_rows(container, Position)) == 1


# ------------------------------------------------------------------ deferred (off-hours) flow


async def test_weekend_news_waits_then_pre_open_then_0920_run(container, panel, clock):
    clock.set(FRI_20_00_IST)
    aid = await container.intake.store(alert(30), source="STREAM")
    await container.evaluator.dispatch()  # Friday night: nothing evaluated
    assert (await tickers(container, aid))[0].status == TickerStatus.DEFERRED and panel.calls == []

    clock.set(MON_09_00_IST)
    panel.answers = [{"still_relevant": True, "expected_direction": "BUY", "expected_gap": "UP", "confidence": 0.7}] * 3
    result = await container.pre_open.run()
    assert result == {"stocks": 1, "prepared": 1}
    assert (await tickers(container, aid))[0].status == TickerStatus.DEFERRED  # no order at 09:00

    clock.set(MON_09_21_IST)
    panel.answers = [buy()] * 3
    await container.evaluator.dispatch()
    (t,) = await tickers(container, aid)
    assert t.status == TickerStatus.DRY_RUN
    user_prompt = panel.calls[-1][1]
    assert "arrived while the market was closed" in user_prompt and "majority_direction" in user_prompt


async def test_overdue_work_rolls_to_next_session(container, panel, broker, clock):
    broker.fail = {"quote"}
    aid = await container.intake.store(alert(31), source="STREAM")
    await container.evaluator.dispatch()  # fails -> retry in 3 min
    clock.set(MON_15_16_IST)  # past the entry window
    await container.evaluator.dispatch()
    (t,) = await tickers(container, aid)
    assert t.status == TickerStatus.DEFERRED and t.status_reason == "ENTRY_WINDOW_CLOSED"
    assert container.calendar.local(t.eligible_at.replace(tzinfo=MON_15_16_IST.tzinfo)).strftime("%a %H:%M") == "Tue 09:20"


async def test_recover_requeues_interrupted_work(container):
    aid = await container.intake.store(alert(32), source="STREAM")
    async with container.sessionmaker() as s, s.begin():
        (await s.execute(select(AlertTicker))).scalars().first().status = TickerStatus.EVALUATING
    assert await container.evaluator.recover() == 1
    assert (await tickers(container, aid))[0].status == TickerStatus.PENDING


# ------------------------------------------------------------------ exits


async def open_paper_position(container, panel, article_id=40):
    panel.answers = [buy()] * 3
    aid = await container.intake.store(alert(article_id), source="STREAM")
    await container.evaluator.dispatch()
    return await get(container, Position, (await tickers(container, aid))[0].position_id)


async def test_stop_loss_exit_without_ai(container, panel, broker):
    pos = await open_paper_position(container, panel)
    broker.ltp = 990  # below SL 994
    calls_before = len(panel.calls)
    await container.exits.run()
    pos = await get(container, Position, pos.id)
    assert pos.status == PositionStatus.CLOSED and pos.exit_reason == "STOP_LOSS" and pos.realized_pnl == -100
    assert len(panel.calls) == calls_before


async def test_ai_exit_and_tighten(container, panel, broker):
    pos = await open_paper_position(container, panel)
    broker.ltp = 1008
    panel.answers = [{"action": "TIGHTEN_SL", "new_stop_loss": 1002, "confidence": 0.7}] * 3
    await container.exits.run()
    pos = await get(container, Position, pos.id)
    assert pos.status == PositionStatus.OPEN and pos.stop_loss == 1002
    assert "ENTRY THESIS" in panel.calls[-1][1]

    panel.answers = [{"action": "TIGHTEN_SL", "new_stop_loss": 990, "confidence": 0.7}] * 3  # looser: refused
    await container.exits.run()
    assert (await get(container, Position, pos.id)).stop_loss == 1002

    panel.answers = [{"action": "EXIT", "confidence": 0.8}] * 2 + [{"action": "HOLD", "confidence": 0.5}]
    await container.exits.run()
    pos = await get(container, Position, pos.id)
    assert pos.status == PositionStatus.CLOSED and pos.exit_reason == "AI_EXIT" and pos.realized_pnl == 80


async def test_intraday_square_off_and_hold_without_indicators(container, panel, broker, clock):
    pos = await open_paper_position(container, panel)
    container.analysis.fail = {"scan_15m"}
    panel.answers = [{"action": "EXIT", "confidence": 0.9}] * 3
    await container.exits.run()
    assert (await get(container, Position, pos.id)).status == PositionStatus.OPEN  # no indicators -> no AI exit
    clock.set(MON_15_16_IST)
    await container.exits.run()
    pos = await get(container, Position, pos.id)
    assert pos.status == PositionStatus.CLOSED and pos.exit_reason == "SQUARE_OFF"


async def test_real_exit_order_and_external_close(container, panel, broker, settings):
    settings.dry_run = False
    pos = await open_paper_position(container, panel, 41)
    broker.broker_positions = [{"tradingsymbol": "INFY", "product": "MIS", "quantity": 2}]
    broker.ltp = 1016  # target 1015
    await container.exits.run()
    pos = await get(container, Position, pos.id)
    exit_order = broker.orders_placed[-1]
    assert exit_order["transaction_type"] == "SELL" and exit_order["tag"] == f"aitx{pos.id}"
    assert pos.status == PositionStatus.CLOSED and pos.exit_reason == "TARGET"

    broker.ltp = 1000
    pos2 = await open_paper_position(container, panel, 42)
    broker.broker_positions = [{"tradingsymbol": "INFY", "product": "MIS", "quantity": 0}]
    await container.exits.run()
    assert (await get(container, Position, pos2.id)).status == PositionStatus.CLOSED_EXTERNAL


async def test_manual_close(container, panel):
    pos = await open_paper_position(container, panel)
    closed = await container.exits.close_now(pos.id)
    assert closed.status == PositionStatus.CLOSED and closed.exit_reason == "MANUAL"


# ------------------------------------------------------------------ archive


async def test_archive_moves_old_rows_but_keeps_live_work(container, panel, broker, clock):
    panel.answers = [no_trade()] * 3
    done = await container.intake.store(alert(50), source="STREAM")
    await container.evaluator.dispatch()
    pos = await open_paper_position(container, panel, 51)  # alert tied to an OPEN position
    clock.set(FRI_20_00_IST)
    waiting = await container.intake.store(alert(52), source="STREAM")  # deferred, not done

    clock.set(MON_10_00_IST + timedelta(days=8))
    stats = await container.archiver.run()
    assert stats["alerts"] == 1 and stats["decisions"] == 1

    assert await get(container, Alert, done) is None
    archived = await get(container, AlertArchive, done)
    assert archived and archived.outcome_summary.startswith("INFY: NO_TRADE")
    assert await get(container, Alert, waiting) is not None
    assert (await get(container, Position, pos.id)).status == PositionStatus.OPEN
    assert len(await all_rows(container, DecisionArchive)) == 1
    assert len(await all_rows(container, ProviderResponseArchive)) == 3


# ------------------------------------------------------------------ market scans sent while closed

SCAN = "Technical scan (day candles, not news): INFY reads {} (9 bullish / 1 bearish signals). RSI 62.0."


async def test_overnight_scan_that_no_longer_holds_is_dropped_without_ai(container, panel, analysis, clock):
    clock.set(FRI_20_00_IST)
    aid = await container.intake.store(alert(80, title=SCAN.format("Strong bullish")), source="MANUAL")
    clock.set(MON_09_21_IST)
    analysis.answers["signals_day"] = signals(up=2, down=6)
    await container.evaluator.dispatch()
    (t,) = await tickers(container, aid)
    assert (t.status, t.status_reason) == (TickerStatus.NO_TRADE, "SCAN_SETUP_GONE") and panel.calls == []


async def test_overnight_scan_that_still_holds_goes_to_ai_with_a_warning(container, panel, analysis, clock):
    clock.set(FRI_20_00_IST)
    aid = await container.intake.store(alert(81, title=SCAN.format("Strong bearish")), source="MANUAL")
    clock.set(MON_09_21_IST)
    analysis.answers["signals_day"] = signals(up=2, down=6)
    panel.answers = [no_trade()] * 3
    await container.evaluator.dispatch()
    (t,) = await tickers(container, aid)
    assert t.status == TickerStatus.NO_TRADE and t.status_reason != "SCAN_SETUP_GONE"
    assert "readings in this headline are OLD" in panel.calls[-1][1]


async def test_stale_scan_leaves_news_and_live_scans_alone(container, panel, analysis, clock):
    clock.set(FRI_20_00_IST)
    old = await container.intake.store(alert(82, title=SCAN.format("Strong bullish")), source="MANUAL")
    news = await container.intake.store(alert(83), source="STREAM")
    clock.set(MON_10_00_IST)
    live = await container.intake.store(alert(84, title=SCAN.format("Strong bullish")), source="MANUAL")
    analysis.answers["signals_day"] = signals(up=2, down=6)
    panel.answers = [no_trade()] * 3
    await container.evaluator.dispatch()
    reasons = {t.alert_id: t.status_reason for t in await tickers(container)}
    assert reasons[old] == "SCAN_SETUP_GONE" and "SCAN_SETUP_GONE" not in (reasons[news], reasons[live])
    assert len(panel.calls) == 1 and "OLD" not in panel.calls[0][1]


# ------------------------------------------------------------------ overnight backlog


async def test_only_the_strongest_overnight_stocks_are_evaluated(container, panel, clock):
    container.settings.deferred_max_stocks = 3
    scan = "Technical scan (day candles, not news): X reads Strong bullish ({} bullish / {} bearish signals)."
    clock.set(FRI_20_00_IST)
    store = container.intake.store
    await store(alert(100, tickers=["NEWSLOW"], urgency_score=0.2, is_breaking=False), source="STREAM")
    await store(alert(101, tickers=["NEWSTOP"], urgency_score=0.9), source="STREAM")
    await store(alert(102, tickers=["SCANLOW"], title=scan.format(7, 3)), source="MANUAL")
    await store(alert(103, tickers=["SCANTOP"], title=scan.format(12, 1)), source="MANUAL")
    await store(alert(104, tickers=["SCANMID"], title=scan.format(9, 2)), source="MANUAL")

    clock.set(MON_09_00_IST)
    panel.answers = [{"still_relevant": True, "expected_direction": "BUY", "confidence": 0.7}] * 3
    assert (await container.pre_open.run())["stocks"] == 3
    left_out = {t.symbol for t in await tickers(container) if t.status_reason == "OVERNIGHT_LIMIT"}
    assert left_out == {"SCANLOW", "SCANMID"}  # news and scans take turns: NEWSTOP, SCANTOP, NEWSLOW

    clock.set(MON_09_21_IST)
    late = await store(alert(105, tickers=["LIVE"]), source="STREAM")  # arrives in market hours: never trimmed
    panel.answers = [no_trade()] * 3
    await container.evaluator.dispatch()
    by_status = {t.symbol: t.status for t in await tickers(container)}
    assert {s for s, st in by_status.items() if st == TickerStatus.NO_TRADE} == {"NEWSTOP", "SCANTOP", "NEWSLOW", "LIVE"}
    assert (await get(container, Alert, late)).status == AlertStatus.COMPLETED


# ------------------------------------------------------------------ stop-loss order at the broker


async def open_live(container, panel, broker, settings, article_id=200):
    settings.dry_run = False
    pos = await open_paper_position(container, panel, article_id)
    broker.broker_positions = [{"tradingsymbol": "INFY", "product": "MIS", "quantity": 10}]
    assert pos.stop_order_id in broker.stops
    return pos


async def test_stop_filled_at_the_broker_closes_the_position_and_blocks_reentry(container, panel, broker, settings):
    pos = await open_live(container, panel, broker, settings)
    broker.stops[pos.stop_order_id] |= {"status": "COMPLETE", "average_price": 993.5}
    broker.broker_positions = [{"tradingsymbol": "INFY", "product": "MIS", "quantity": 0}]
    sent = len(broker.orders_placed)
    await container.exits.run()
    pos = await get(container, Position, pos.id)
    assert (pos.status, pos.exit_reason, pos.exit_price, pos.realized_pnl) == ("CLOSED", "STOP_LOSS", 993.5, -65)
    assert len(broker.orders_placed) == sent  # no second exit order

    again = await container.intake.store(alert(201), source="STREAM")
    await container.evaluator.dispatch()
    assert (await tickers(container, again))[0].status_reason == "STOPPED_OUT_TODAY"


async def test_our_exit_cancels_the_stop_first(container, panel, broker, settings):
    pos = await open_live(container, panel, broker, settings)
    broker.ltp = 1016
    await container.exits.run()
    assert broker.stops[pos.stop_order_id]["status"] == "CANCELLED"
    assert (await get(container, Position, pos.id)).exit_reason == "TARGET"


async def test_no_exit_order_while_the_stop_may_still_be_live(container, panel, broker, settings):
    pos = await open_live(container, panel, broker, settings)
    broker.ltp, broker.fail = 1016, {"cancel_order"}
    sent = len(broker.orders_placed)
    await container.exits.run()
    assert len(broker.orders_placed) == sent
    assert (await get(container, Position, pos.id)).status == PositionStatus.OPEN
    broker.fail = set()
    await container.exits.run()
    assert (await get(container, Position, pos.id)).status == PositionStatus.CLOSED


async def test_stop_partly_filled_leaves_only_the_rest_to_close(container, panel, broker, settings):
    pos = await open_live(container, panel, broker, settings)
    broker.stops[pos.stop_order_id]["filled_quantity"] = 4
    broker.ltp = 1016
    await container.exits.run()
    assert broker.orders_placed[-1]["quantity"] == 6


async def test_position_closed_by_hand_takes_its_stop_with_it(container, panel, broker, settings):
    pos = await open_live(container, panel, broker, settings)
    broker.broker_positions = [{"tradingsymbol": "INFY", "product": "MIS", "quantity": 0}]
    await container.exits.run()
    assert broker.stops[pos.stop_order_id]["status"] == "CANCELLED"
    assert (await get(container, Position, pos.id)).status == PositionStatus.CLOSED_EXTERNAL


async def test_missing_or_lapsed_stop_is_placed_again_once(container, panel, broker, settings):
    settings.dry_run, broker.fail = False, {"place_stop"}
    pos = await open_paper_position(container, panel, 210)
    assert pos.status == PositionStatus.OPEN and pos.stop_order_id is None
    assert any(n.kind == "STOP_ORDER_FAILED" for n in await all_rows(container, Notification))
    broker.broker_positions = [{"tradingsymbol": "INFY", "product": "MIS", "quantity": 10}]
    broker.fail, panel.answers = set(), [{"action": "HOLD", "confidence": 0.5}] * 3
    await container.exits.run()
    await container.exits.run()
    first = (await get(container, Position, pos.id)).stop_order_id
    assert list(broker.stops) == [first]
    broker.forgotten.add(first)  # next day: yesterday's order is gone
    await container.exits.run()
    assert (await get(container, Position, pos.id)).stop_order_id not in (None, first) and len(broker.stops) == 2


async def test_tightening_moves_the_stop_order(container, panel, broker, settings):
    pos = await open_live(container, panel, broker, settings)
    broker.ltp = 1008
    panel.answers = [{"action": "TIGHTEN_SL", "new_stop_loss": 1002.03, "confidence": 0.7}] * 3
    await container.exits.run()
    assert broker.stops[pos.stop_order_id]["trigger_price"] == 1002.0


# ------------------------------------------------------------------ price and market at order time


async def test_trade_is_judged_on_the_price_after_the_ai_answered(container, panel, broker):
    answer = panel.vote

    async def slow_vote(*args):
        broker.ltp = 1014  # nearly at the target by now
        return await answer(*args)

    panel.vote, panel.answers = slow_vote, [buy()] * 3
    aid = await container.intake.store(alert(220), source="STREAM")
    await container.evaluator.dispatch()
    assert (await tickers(container, aid))[0].status_reason == "REWARD_RISK_TOO_LOW"


async def test_no_buy_in_a_falling_market_and_paper_pays_the_spread(container, panel, broker):
    broker.nifty_change_pct = -0.4
    panel.answers = [buy()] * 3
    aid = await container.intake.store(alert(221), source="STREAM")
    await container.evaluator.dispatch()
    assert (await tickers(container, aid))[0].status_reason == "AGAINST_MARKET"

    broker.nifty_change_pct = 0.4
    broker.depth = {"buy": [{"price": 999.5}], "sell": [{"price": 1000.5}]}
    pos = await open_paper_position(container, panel, 222)
    assert pos.entry_price == 1000.5
