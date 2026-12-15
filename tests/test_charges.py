"""Order charges, the daily summary and the report endpoints."""

from __future__ import annotations

from datetime import date, timedelta

import pytest
from sqlalchemy import select

from app.models import (
    ChargeStatus,
    DailySummary,
    OrderCharge,
    OrderChargeArchive,
    Position,
    PositionStatus,
)
from app.services.charges import estimate_charges, parse_kite_charges
from tests.conftest import MON_10_00_IST
from tests.test_flow import get, open_paper_position
from tests.test_integrations import api

MONDAY = date(2026, 12, 14)


async def legs(c, model=OrderCharge):
    async with c.sessionmaker() as s:
        return (await s.execute(select(model).order_by(model.id))).scalars().all()


async def summary(c, day=MONDAY, mode="PAPER"):
    async with c.sessionmaker() as s:
        return await s.get(DailySummary, (day, mode))


# ------------------------------------------------------------------ pure functions


@pytest.mark.parametrize(
    ("product", "side", "qty", "expected"),
    [
        # 10 x 1000 intraday buy: brokerage 0.03% = 3, stamp 0.003% = 0.3, exch 0.297, sebi 0.01, GST 18% of 3.307
        ("MIS", "BUY", 10, {"brokerage": 3.0, "stt": 0.0, "stamp_duty": 0.3, "gst": 0.6, "total": 4.21}),
        ("MIS", "SELL", 10, {"brokerage": 3.0, "stt": 2.5, "stamp_duty": 0.0, "gst": 0.6, "total": 6.41}),
        # delivery: no brokerage, STT 0.1% both sides, stamp 0.015% on the buy
        ("CNC", "BUY", 10, {"brokerage": 0.0, "stt": 10.0, "stamp_duty": 1.5, "gst": 0.06, "total": 11.87}),
        ("CNC", "SELL", 10, {"brokerage": 0.0, "stt": 10.0, "stamp_duty": 0.0, "gst": 0.06, "total": 10.37}),
        # brokerage is capped at Rs 20 per order
        ("MIS", "BUY", 1000, {"brokerage": 20.0}),
    ],
)
def test_rate_card_estimate(settings, product, side, qty, expected):
    got = estimate_charges(settings, product, side, qty, 1000.0)
    for key, value in expected.items():
        assert got[key] == pytest.approx(value, abs=0.005), key


def test_parse_kite_charges():
    item = {"charges": {"brokerage": 20, "transaction_tax": 5, "gst": 3.6, "stamp_duty": 1, "total": 29.6}}
    assert parse_kite_charges(item) == {
        "brokerage": 20.0,
        "stt": 5.0,
        "exchange_txn_charge": 0.0,
        "sebi_charge": 0.0,
        "stamp_duty": 1.0,
        "gst": 3.6,
        "total": 29.6,
    }
    assert parse_kite_charges({"charges": {"brokerage": 1}}) is None  # no total -> unusable
    assert parse_kite_charges(None) is None


# ------------------------------------------------------------------ recording


async def test_round_trip_records_both_legs_position_net_and_day(container, panel, broker):
    pos = await open_paper_position(container, panel)
    broker.ltp = 990  # stop loss -> gross -100
    await container.exits.run()
    stats = await container.charges.run()
    assert stats["legs_added"] == 2 and stats["calculated"] == 2

    entry, exit_ = await legs(container)
    assert (entry.leg, entry.transaction_type, entry.price, entry.turnover) == ("ENTRY", "BUY", 1000, 10000)
    assert (exit_.leg, exit_.transaction_type, exit_.price, exit_.turnover) == ("EXIT", "SELL", 990, 9900)
    assert entry.status == ChargeStatus.CALCULATED and entry.total == 8.91 and entry.stt == 2.5 and entry.gst == 0.95
    assert entry.trade_date == MONDAY and entry.is_paper and entry.raw["charges"]["total"] == 8.91
    sent = broker.charge_requests[0][0]
    assert sent["product"] == "MIS" and sent["average_price"] == 1000 and sent["quantity"] == 10

    pos = await get(container, Position, pos.id)
    assert pos.charges_total == 17.82 and pos.net_pnl == -117.82

    day = await summary(container)
    assert (day.orders_executed, day.buy_orders, day.sell_orders, day.orders_failed) == (2, 1, 1, 0)
    assert (day.positions_opened, day.positions_closed, day.winners, day.losers) == (1, 1, 0, 1)
    assert day.turnover == 19900 and day.brokerage == 10 and day.stt == 5 and day.total_charges == 17.82
    assert day.gross_pnl == -100 and day.net_pnl == -117.82 and day.charges_pending == 0
    assert (await summary(container, mode="LIVE")).orders_executed == 0

    requests = len(broker.charge_requests)
    await container.charges.run()  # nothing new: no second Kite call, same numbers
    assert len(broker.charge_requests) == requests and len(await legs(container)) == 2


async def test_entry_charges_count_toward_daily_loss(container, panel):
    await open_paper_position(container, panel)
    await container.charges.run()
    open_count, _, today_pnl = await container.evaluator._exposure()
    assert open_count == 1 and today_pnl == -8.91


async def test_paper_charges_estimated_when_kite_is_down(container, panel, broker):
    broker.fail = {"order_charges"}
    await open_paper_position(container, panel)
    await container.charges.run()
    (leg,) = await legs(container)
    assert leg.status == ChargeStatus.ESTIMATED and leg.total == 4.21 and "order_charges down" in leg.last_error
    assert (await summary(container)).charges_estimated == 1


async def test_live_charges_retry_then_fall_back_to_estimate(container, panel, broker, settings):
    settings.dry_run = False
    settings.charges_kite_max_attempts = 3
    broker.fail = {"order_charges"}
    pos = await open_paper_position(container, panel)  # live order (dry_run off)
    assert not pos.is_paper
    await container.charges.run()
    await container.charges.run()
    (leg,) = await legs(container)
    assert leg.status == ChargeStatus.PENDING and leg.attempts == 2 and leg.order_id == "OID1"
    day = await summary(container, mode="LIVE")
    assert day.orders_executed == 1 and day.charges_pending == 1 and day.total_charges == 0

    await container.charges.run()
    (leg,) = await legs(container)
    assert leg.status == ChargeStatus.ESTIMATED and leg.total == 4.21
    assert (await summary(container, mode="LIVE")).total_charges == 4.21


async def test_live_charges_recover_when_kite_comes_back(container, panel, broker, settings):
    settings.dry_run = False
    broker.fail = {"order_charges"}
    await open_paper_position(container, panel)
    await container.charges.run()
    broker.fail = set()
    await container.charges.run()
    (leg,) = await legs(container)
    assert leg.status == ChargeStatus.CALCULATED and leg.total == 8.91 and leg.attempts == 2


async def _closed_cnc(c, opened, closed, symbol="TCS"):
    async with c.sessionmaker() as s, s.begin():
        pos = Position(
            symbol=symbol,
            exchange="NSE",
            side="BUY",
            product="CNC",
            quantity=10,
            is_paper=True,
            status=PositionStatus.CLOSED,
            entry_tag=f"t{symbol}{opened.day}",
            entry_price=1000,
            exit_price=1010,
            realized_pnl=100,
            stop_loss=980,
            target=1050,
            opened_at=opened,
            closed_at=closed,
        )
        s.add(pos)
    return pos


async def test_dp_charge_only_when_delivery_shares_leave_demat(container):
    swing = await _closed_cnc(container, MON_10_00_IST, MON_10_00_IST + timedelta(days=1), "TCS")
    same_day = await _closed_cnc(container, MON_10_00_IST, MON_10_00_IST + timedelta(hours=2), "WIPRO")
    await container.charges.run()
    by = {(r.position_id, r.leg): r for r in await legs(container)}
    assert by[(swing.id, "EXIT")].dp_charge == 15.34 and by[(swing.id, "EXIT")].total == 24.25
    assert by[(swing.id, "ENTRY")].dp_charge == 0
    assert by[(same_day.id, "EXIT")].dp_charge == 0  # never reached the demat
    tuesday = await summary(container, MONDAY + timedelta(days=1))
    assert tuesday.dp_charge == 15.34 and tuesday.orders_executed == 1 and tuesday.gross_pnl == 100
    assert (await get(container, Position, swing.id)).net_pnl == round(100 - 8.91 - 24.25, 2)


# ------------------------------------------------------------------ archive + API


async def test_archive_keeps_charges_with_position_and_reports_keep_history(container, panel, broker, clock):
    pos = await open_paper_position(container, panel)
    broker.ltp = 990
    await container.exits.run()
    await container.charges.run()

    clock.set(MON_10_00_IST + timedelta(days=8))
    await container.archiver.run()
    assert await legs(container) == [] and len(await legs(container, OrderChargeArchive)) == 2
    await container.charges.rebuild_day(MONDAY, True)  # rebuilt from the archive: same numbers
    assert (await summary(container)).total_charges == 17.82

    app, client = await api(container)
    async with app.router.lifespan_context(app), client:
        body = (await client.get("/api/v1/reports/daily", params={"mode": "paper"})).json()
        (day,) = body["days"]
        assert day["trade_date"] == "2026-12-14" and day["orders_executed"] == 2 and day["net_pnl"] == -117.82
        assert body["totals"]["PAPER"]["total_charges"] == 17.82 and body["totals"]["PAPER"]["trading_days"] == 1

        detail = (await client.get("/api/v1/reports/daily/2026-12-14")).json()
        assert [o["leg"] for o in detail["orders"]] == ["ENTRY", "EXIT"] and detail["orders"][0]["mode"] == "PAPER"
        assert [s["mode"] for s in detail["summary"]] == ["LIVE", "PAPER"]

        p = (await client.get(f"/api/v1/positions/{pos.id}")).json()
        assert p["net_pnl"] == -117.82 and [leg["total"] for leg in p["charges"]] == [8.91, 8.91]

        r = (await client.post("/api/v1/reports/daily/rebuild", params={"from_date": "2026-12-14"})).json()
        assert r["summaries_rebuilt"] == 2
        assert (await client.get("/api/v1/reports/daily", params={"mode": "x"})).status_code == 422
        assert (await client.post("/api/v1/jobs/charges/run")).status_code == 200
