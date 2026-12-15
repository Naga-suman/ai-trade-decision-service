"""Order charges and the per-day trading summary.

Every filled order this service makes (a position's ENTRY leg, and its EXIT leg
once closed) gets one ``order_charges`` row:

1. The charges job finds filled legs with no row yet and adds them as PENDING.
2. It asks Kite's contract-note calculator (POST /margins/charges on
   kite-connect-analysis) for the exact brokerage, STT, exchange, SEBI, stamp
   duty and GST, all pending legs in one call -> CALCULATED.
3. If Kite can't answer, paper legs (and live legs after
   CHARGES_KITE_MAX_ATTEMPTS tries) are computed from the configured rate card
   -> ESTIMATED, so a day's totals never have holes.
4. DP charges (a depository fee on delivery sells, which Kite's note leaves
   out) are added once per scrip per day when delivery shares leave the demat.
5. The position gets charges_total, and net_pnl once every leg is known.
6. The ``daily_summaries`` row for each affected day is rebuilt.

A day's net P&L is cash-basis: gross P&L of positions closed that day minus
all charges paid that day (a delivery trade's buy charges land on the buy day).
"""

from __future__ import annotations

import logging
from datetime import date, datetime, time, timedelta
from typing import Any

from sqlalchemy import and_, exists, func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.config import Settings
from app.gateways.kite import BrokerGateway, GatewayError
from app.market_calendar import Clock, MarketCalendar
from app.models import (
    ChargeLeg,
    ChargeStatus,
    DailySummary,
    OrderCharge,
    OrderChargeArchive,
    Position,
    PositionArchive,
    PositionStatus,
)
from app.services.locks import job_lock

log = logging.getLogger(__name__)

CHARGE_FIELDS = ("brokerage", "stt", "exchange_txn_charge", "sebi_charge", "stamp_duty", "gst", "dp_charge")
DONE_CHARGES = (ChargeStatus.CALCULATED, ChargeStatus.ESTIMATED)


def mode_of(is_paper: bool) -> str:
    return "PAPER" if is_paper else "LIVE"


def _num(value: Any) -> float:
    try:
        return float(value or 0)
    except (TypeError, ValueError):
        return 0.0


def parse_kite_charges(item: dict[str, Any] | None) -> dict[str, float] | None:
    """One entry of Kite's virtual-contract-note response -> our columns (None if unusable)."""
    c = (item or {}).get("charges") or {}
    if c.get("total") is None:
        return None
    gst = c.get("gst")
    values = {
        "brokerage": _num(c.get("brokerage")),
        "stt": _num(c.get("transaction_tax")),
        "exchange_txn_charge": _num(c.get("exchange_turnover_charge")),
        "sebi_charge": _num(c.get("sebi_turnover_charge")),
        "stamp_duty": _num(c.get("stamp_duty")),
        "gst": _num(gst.get("total") if isinstance(gst, dict) else gst),
    }
    values["total"] = _num(c.get("total"))
    return values


def estimate_charges(s: Settings, product: str, side: str, quantity: int, price: float) -> dict[str, float]:
    """Charges for one order from the configured rate card (used when Kite can't answer)."""
    turnover = quantity * price
    intraday = product == "MIS"
    buy = side == "BUY"
    if intraday:
        brokerage = min(turnover * s.charge_brokerage_intraday_pct / 100, s.charge_brokerage_max)
        stt = 0.0 if buy else turnover * s.charge_stt_intraday_sell_pct / 100
        stamp = turnover * s.charge_stamp_intraday_buy_pct / 100 if buy else 0.0
    else:
        brokerage = turnover * s.charge_brokerage_delivery_pct / 100
        stt = turnover * s.charge_stt_delivery_pct / 100
        stamp = turnover * s.charge_stamp_delivery_buy_pct / 100 if buy else 0.0
    exchange = turnover * s.charge_exchange_txn_pct / 100
    sebi = turnover * s.charge_sebi_per_crore / 10_000_000
    gst = (brokerage + exchange + sebi) * s.charge_gst_pct / 100
    values = {
        "brokerage": round(brokerage, 2),
        "stt": round(stt, 2),
        "exchange_txn_charge": round(exchange, 2),
        "sebi_charge": round(sebi, 2),
        "stamp_duty": round(stamp, 2),
        "gst": round(gst, 2),
    }
    values["total"] = round(sum(values.values()), 2)
    return values


class ChargesRecorder:
    def __init__(
        self,
        settings: Settings,
        engine: AsyncEngine,
        sessionmaker: async_sessionmaker[AsyncSession],
        broker: BrokerGateway,
        calendar: MarketCalendar,
        clock: Clock,
    ) -> None:
        self.s = settings
        self.engine = engine
        self.sessionmaker = sessionmaker
        self.broker = broker
        self.calendar = calendar
        self.clock = clock

    # ------------------------------------------------------------------ job
    async def run(self) -> dict[str, int]:
        async with job_lock(self.engine, "charges") as got:
            if not got:
                return {"skipped_locked": 1}
            stats = {"legs_added": await self._add_missing_legs(), "calculated": 0, "estimated": 0, "still_pending": 0}
            touched_positions: set[int] = set()
            days: set[tuple[date, bool]] = {(self.today(), False), (self.today(), True)}
            pending = await self._pending_rows()
            if pending:
                await self._price_rows(pending, stats)
                touched_positions = {r.position_id for r in pending}
                days |= {(r.trade_date, r.is_paper) for r in pending}
            days |= await self._refresh_positions(touched_positions)
            for day, paper in sorted(days):
                await self.rebuild_day(day, paper)
            stats["days_rebuilt"] = len(days)
            log.info("charges: %s", stats)
            return stats

    def today(self) -> date:
        return self.calendar.local(self.clock.now()).date()

    # ------------------------------------------------------------------ step 1: legs
    async def _add_missing_legs(self) -> int:
        has_leg = lambda leg: exists().where(  # noqa: E731
            and_(OrderCharge.position_id == Position.id, OrderCharge.leg == leg)
        )
        async with self.sessionmaker() as s:
            entries = (
                (
                    await s.execute(
                        select(Position).where(
                            Position.entry_price.is_not(None),
                            Position.opened_at.is_not(None),
                            Position.status != PositionStatus.FAILED,
                            ~has_leg(ChargeLeg.ENTRY),
                        )
                    )
                )
                .scalars()
                .all()
            )
            exits = (
                (
                    await s.execute(
                        select(Position).where(
                            Position.status == PositionStatus.CLOSED,
                            Position.exit_price.is_not(None),
                            Position.closed_at.is_not(None),
                            ~has_leg(ChargeLeg.EXIT),
                        )
                    )
                )
                .scalars()
                .all()
            )
        added = 0
        for pos in entries:
            added += await self._insert_leg(pos, ChargeLeg.ENTRY)
        for pos in exits:
            added += await self._insert_leg(pos, ChargeLeg.EXIT)
        return added

    async def _insert_leg(self, pos: Position, leg: str) -> int:
        if leg == ChargeLeg.ENTRY:
            side, price, when, order_id, tag = pos.side, pos.entry_price, pos.opened_at, pos.entry_order_id, pos.entry_tag
        else:
            side = "SELL" if pos.side == "BUY" else "BUY"
            price, when, order_id, tag = pos.exit_price, pos.closed_at, pos.exit_order_id, pos.exit_tag
        now = self.clock.now()
        row = OrderCharge(
            position_id=pos.id,
            leg=leg,
            trade_date=self.calendar.local(when).date(),
            is_paper=pos.is_paper,
            order_id=order_id,
            tag=tag,
            symbol=pos.symbol,
            exchange=pos.exchange,
            product=pos.product,
            transaction_type=side,
            quantity=pos.quantity,
            price=float(price),
            turnover=round(pos.quantity * float(price), 2),
            status=ChargeStatus.PENDING,
            attempts=0,
            created_at=now,
            updated_at=now,
        )
        try:
            async with self.sessionmaker() as s, s.begin():
                s.add(row)
        except IntegrityError:  # another instance added it first
            return 0
        return 1

    # ------------------------------------------------------------------ step 2-4: prices
    async def _pending_rows(self) -> list[OrderCharge]:
        async with self.sessionmaker() as s:
            q = select(OrderCharge).where(OrderCharge.status == ChargeStatus.PENDING).order_by(OrderCharge.id)
            return list((await s.execute(q)).scalars().all())

    def _kite_params(self, r: OrderCharge) -> dict[str, Any]:
        return {
            "order_id": r.order_id or r.tag or f"paper-{r.position_id}-{r.leg}",
            "exchange": r.exchange,
            "tradingsymbol": r.symbol,
            "transaction_type": r.transaction_type,
            "variety": "regular",
            "product": r.product,
            "order_type": "MARKET",
            "quantity": r.quantity,
            "price": r.price,
            "average_price": r.price,
        }

    async def _price_rows(self, rows: list[OrderCharge], stats: dict[str, int]) -> None:
        kite: list[dict[str, float] | None] = [None] * len(rows)
        raws: list[Any] = [None] * len(rows)
        error: str | None = None
        try:
            response = await self.broker.order_charges([self._kite_params(r) for r in rows])
            if len(response) != len(rows):
                raise GatewayError(f"charges response has {len(response)} items for {len(rows)} orders")
            kite = [parse_kite_charges(item) for item in response]
            raws = list(response)
        except GatewayError as exc:
            error = str(exc)[:500]
            log.warning("charges from Kite unavailable: %s", exc)

        now = self.clock.now()
        async with self.sessionmaker() as s, s.begin():
            for r, values, raw in zip(rows, kite, raws, strict=True):
                row = await s.get(OrderCharge, r.id)
                if row is None or row.status != ChargeStatus.PENDING:
                    continue
                row.attempts = (row.attempts or 0) + 1
                row.updated_at = now
                if values is not None:
                    row.status = ChargeStatus.CALCULATED
                    row.raw = raw if isinstance(raw, dict) else None
                elif row.is_paper or row.attempts >= self.s.charges_kite_max_attempts:
                    values = estimate_charges(self.s, row.product, row.transaction_type, row.quantity, row.price)
                    row.status = ChargeStatus.ESTIMATED
                    row.last_error = error or "Kite returned no charges for this order"
                else:
                    row.last_error = error or "Kite returned no charges for this order"
                    stats["still_pending"] += 1
                    continue
                for name in CHARGE_FIELDS[:-1]:
                    setattr(row, name, values[name])
                row.dp_charge = await self._dp_charge(s, row)
                row.total = round(values["total"] + row.dp_charge, 2)
                row.calculated_at = now
                stats["calculated" if row.status == ChargeStatus.CALCULATED else "estimated"] += 1

    async def _dp_charge(self, s: AsyncSession, row: OrderCharge) -> float:
        """Delivery sells pay a depository fee once per scrip per day, but only
        when the shares were already in the demat (not bought the same day)."""
        if row.leg != ChargeLeg.EXIT or row.product != "CNC" or row.transaction_type != "SELL":
            return 0.0
        entry_day = await s.scalar(
            select(OrderCharge.trade_date).where(OrderCharge.position_id == row.position_id, OrderCharge.leg == ChargeLeg.ENTRY)
        )
        if entry_day is None:
            pos = await s.get(Position, row.position_id)
            entry_day = self.calendar.local(pos.opened_at).date() if pos and pos.opened_at else None
        if entry_day == row.trade_date:
            return 0.0
        already = await s.scalar(
            select(func.count(OrderCharge.id)).where(
                OrderCharge.symbol == row.symbol,
                OrderCharge.trade_date == row.trade_date,
                OrderCharge.is_paper == row.is_paper,
                OrderCharge.dp_charge > 0,
                OrderCharge.id != row.id,
            )
        )
        return 0.0 if already else round(self.s.dp_charge_per_scrip, 2)

    # ------------------------------------------------------------------ step 5: positions
    async def _refresh_positions(self, position_ids: set[int]) -> set[tuple[date, bool]]:
        """Write charges_total / net_pnl on the positions; returns the days whose P&L changed."""
        days: set[tuple[date, bool]] = set()
        async with self.sessionmaker() as s, s.begin():
            # Also pick up positions closed since the last run whose legs were already priced.
            stale = select(Position.id).where(Position.status == PositionStatus.CLOSED, Position.net_pnl.is_(None))
            ids = set(position_ids) | set((await s.execute(stale)).scalars())
            for pid in ids:
                pos = await s.get(Position, pid)
                if pos is None:
                    continue
                legs = (await s.execute(select(OrderCharge).where(OrderCharge.position_id == pid))).scalars().all()
                done = [leg for leg in legs if leg.status in DONE_CHARGES]
                pos.charges_total = round(sum(leg.total for leg in done), 2) if done else None
                expected = {ChargeLeg.ENTRY} | ({ChargeLeg.EXIT} if pos.status == PositionStatus.CLOSED else set())
                complete = expected <= {leg.leg for leg in done}
                if pos.status == PositionStatus.CLOSED and complete and pos.realized_pnl is not None:
                    pos.net_pnl = round(pos.realized_pnl - (pos.charges_total or 0), 2)
                    days.add((self.calendar.local(pos.closed_at).date(), pos.is_paper))
                else:
                    pos.net_pnl = None
        return days

    # ------------------------------------------------------------------ step 6: day summary
    def _day_window(self, day: date) -> tuple[datetime, datetime]:
        start = self.calendar.at(day, time(0, 0))
        return start, self.calendar.at(day + timedelta(days=1), time(0, 0))

    async def rebuild_day(self, day: date, is_paper: bool) -> DailySummary:
        """Recompute one day's summary from the working and archive tables."""
        start, end = self._day_window(day)
        totals: dict[str, float] = {f: 0.0 for f in (*CHARGE_FIELDS, "total", "turnover")}
        counts = {"orders": 0, "buy": 0, "sell": 0, "pending": 0, "estimated": 0}
        opened = closed = winners = losers = failed = 0
        gross = 0.0
        async with self.sessionmaker() as s:
            for model in (OrderCharge, OrderChargeArchive):
                rows = (await s.execute(select(model).where(model.trade_date == day, model.is_paper == is_paper))).scalars()
                for r in rows:
                    counts["orders"] += 1
                    counts["buy" if r.transaction_type == "BUY" else "sell"] += 1
                    totals["turnover"] += r.turnover or 0
                    if r.status == ChargeStatus.PENDING:
                        counts["pending"] += 1
                        continue
                    counts["estimated"] += r.status == ChargeStatus.ESTIMATED
                    for f in (*CHARGE_FIELDS, "total"):
                        totals[f] += getattr(r, f) or 0
            for model in (Position, PositionArchive):
                mine = model.is_paper == is_paper
                opened += (
                    await s.scalar(select(func.count(model.id)).where(mine, model.opened_at >= start, model.opened_at < end)) or 0
                )
                failed += (
                    await s.scalar(
                        select(func.count(model.id)).where(
                            mine, model.status == PositionStatus.FAILED, model.created_at >= start, model.created_at < end
                        )
                    )
                    or 0
                )
                for pnl in (
                    await s.execute(
                        select(model.realized_pnl).where(
                            mine, model.status == PositionStatus.CLOSED, model.closed_at >= start, model.closed_at < end
                        )
                    )
                ).scalars():
                    closed += 1
                    gross += pnl or 0
                    winners += (pnl or 0) > 0
                    losers += (pnl or 0) < 0

        values = {
            "orders_executed": counts["orders"],
            "buy_orders": counts["buy"],
            "sell_orders": counts["sell"],
            "orders_failed": failed,
            "turnover": round(totals["turnover"], 2),
            **{f: round(totals[f], 2) for f in CHARGE_FIELDS},
            "total_charges": round(totals["total"], 2),
            "charges_pending": counts["pending"],
            "charges_estimated": counts["estimated"],
            "positions_opened": opened,
            "positions_closed": closed,
            "winners": winners,
            "losers": losers,
            "gross_pnl": round(gross, 2),
            "net_pnl": round(gross - totals["total"], 2),
            "updated_at": self.clock.now(),
        }
        async with self.sessionmaker() as s, s.begin():
            row = await s.get(DailySummary, (day, mode_of(is_paper)))
            if row is None:
                row = DailySummary(trade_date=day, mode=mode_of(is_paper))
                s.add(row)
            for k, v in values.items():
                setattr(row, k, v)
        return row

    async def rebuild_range(self, start: date, end: date) -> int:
        n, day = 0, start
        while day <= end:
            for paper in (False, True):
                await self.rebuild_day(day, paper)
                n += 1
            day += timedelta(days=1)
        return n

    async def charges_on(self, day: date, is_paper: bool) -> float:
        """Charges already recorded for a day (used by the daily loss limit)."""
        async with self.sessionmaker() as s:
            return float(
                await s.scalar(
                    select(func.coalesce(func.sum(OrderCharge.total), 0.0)).where(
                        OrderCharge.trade_date == day, OrderCharge.is_paper == is_paper
                    )
                )
                or 0.0
            )
