"""Order execution through kite-connect-analysis (or on paper when DRY_RUN=true).

Idempotency: every entry order carries tag ``aitd<decision_id>`` and the
position row (unique entry_tag) is written BEFORE the order is sent, so a
decision can never place two orders, and an order whose outcome is unknown
can be found again by its tag.

Live positions also get a stop-loss order at the broker (tag ``aits<position_id>``),
so they stay protected while this service, the server or the Kite login is down. It
is always cancelled before this service closes the position itself: a stop left
behind would open a new position in the other direction.
"""

from __future__ import annotations

import asyncio
import logging
import math
from dataclasses import dataclass
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.activity import log_event
from app.config import Settings
from app.db import as_utc
from app.gateways.kite import BrokerGateway, GatewayError
from app.market_calendar import Clock
from app.models import Position, PositionStatus
from app.services.notifications import NotificationKind, Notifier

log = logging.getLogger(__name__)

PRODUCT_CODES = {"INTRADAY": "MIS", "DELIVERY": "CNC"}
DONE_ORDER = "COMPLETE"
DEAD_ORDER = {"REJECTED", "CANCELLED"}


def entry_tag(decision_id: int) -> str:
    return f"aitd{decision_id}"[:20]


def stop_tag(position_id: int) -> str:
    return f"aits{position_id}"[:20]


def on_tick(price: float, tick: float, side: str) -> float:
    """The stop price on the exchange's price step, rounded away from the market (never tighter)."""
    steps = round(price / tick, 6)
    return round((math.floor(steps) if side == "BUY" else math.ceil(steps)) * tick, 2)


def exit_tag(position_id: int) -> str:
    return f"aitx{position_id}"[:20]


def pnl(side: str, entry: float | None, exit_: float | None, qty: int) -> float | None:
    if entry is None or exit_ is None:
        return None
    return round(((exit_ - entry) if side == "BUY" else (entry - exit_)) * qty, 2)


@dataclass
class OrderState:
    status: str | None  # COMPLETE / REJECTED / CANCELLED / OPEN ... / None if unknown
    average_price: float | None = None
    message: str | None = None
    filled: int = 0


def latest_order_state(history: list[dict[str, Any]]) -> OrderState:
    if not history:
        return OrderState(None)
    last = history[-1]
    avg = last.get("average_price")
    return OrderState(
        str(last.get("status") or "").upper() or None,
        float(avg) if avg else None,
        last.get("status_message"),
        int(last.get("filled_quantity") or 0),
    )


def _is_final(status: str | None) -> bool:
    return (status or "").upper() in {DONE_ORDER, "EXPIRED", *DEAD_ORDER}


@dataclass
class EntryResult:
    position: Position | None
    ticker_status: str  # DRY_RUN | ORDER_PLACED | ORDER_FAILED
    reason: str | None = None


class Executor:
    def __init__(
        self,
        settings: Settings,
        sessionmaker: async_sessionmaker[AsyncSession],
        broker: BrokerGateway,
        notifier: Notifier,
        clock: Clock,
    ) -> None:
        self.s = settings
        self.sessionmaker = sessionmaker
        self.broker = broker
        self.notifier = notifier
        self.clock = clock

    def _order(self, symbol: str, side: str, qty: int, product_code: str, tag: str) -> dict[str, Any]:
        order: dict[str, Any] = {
            "exchange": self.s.exchange,
            "tradingsymbol": symbol,
            "transaction_type": side,
            "quantity": qty,
            "product": product_code,
            "order_type": "MARKET",
            "variety": "regular",
            "tag": tag,
        }
        if self.s.order_market_protection is not None:
            order["market_protection"] = self.s.order_market_protection
        return order

    async def wait_for_fill(self, order_id: str) -> OrderState:
        deadline = asyncio.get_running_loop().time() + self.s.order_fill_wait_seconds
        state = OrderState(None)
        while True:
            try:
                state = latest_order_state(await self.broker.order_history(order_id))
            except GatewayError as exc:
                log.warning("order history %s unavailable: %s", order_id, exc)
            if state.status == DONE_ORDER or state.status in DEAD_ORDER:
                return state
            if asyncio.get_running_loop().time() >= deadline:
                return state
            await asyncio.sleep(1.0)

    # -- entries -------------------------------------------------------------------
    async def open_position(
        self,
        *,
        decision_id: int,
        symbol: str,
        side: str,
        product: str,
        quantity: int,
        stop_loss: float,
        target: float,
        time_horizon_minutes: int | None,
        thesis: str,
        ltp: float,
        dry_run: bool,
    ) -> EntryResult:
        tag = entry_tag(decision_id)
        product_code = PRODUCT_CODES[product]
        now = self.clock.now()
        async with self.sessionmaker() as s, s.begin():
            existing = await s.scalar(select(Position).where(Position.entry_tag == tag))
            if existing:
                log.warning("decision %s already has position %s; not ordering again", decision_id, existing.id)
                status = "DRY_RUN" if existing.is_paper else "ORDER_PLACED"
                return EntryResult(existing, status, "ALREADY_EXECUTED")
            pos = Position(
                symbol=symbol,
                exchange=self.s.exchange,
                side=side,
                product=product_code,
                quantity=quantity,
                is_paper=dry_run,
                status=PositionStatus.SUBMITTING,
                entry_decision_id=decision_id,
                entry_tag=tag,
                stop_loss=stop_loss,
                target=target,
                time_horizon_minutes=time_horizon_minutes,
                thesis=thesis[:4000],
                last_price=ltp,
                created_at=now,
                updated_at=now,
            )
            s.add(pos)

        if dry_run:
            await self.update(pos, status=PositionStatus.OPEN, entry_price=ltp, opened_at=now)
            await self._notify_open(pos, paper=True)
            return EntryResult(pos, "DRY_RUN")

        try:
            order_id = await self.broker.place_order(self._order(symbol, side, quantity, product_code, tag))
        except GatewayError as exc:
            if exc.unknown_outcome:
                await self.update(pos, status=PositionStatus.SUBMIT_UNKNOWN, note=str(exc)[:500])
                await self.notifier.notify(
                    NotificationKind.ORDER_OUTCOME_UNKNOWN,
                    f"Order outcome unknown: {side} {quantity} {symbol}",
                    f"Sending order {tag} failed mid-way ({exc}). It will be reconciled by tag on the next exit check.",
                    severity="CRITICAL",
                    payload={"position_id": pos.id, "tag": tag},
                )
                return EntryResult(pos, "ORDER_PLACED", "OUTCOME_UNKNOWN_RECONCILING")
            await self.update(pos, status=PositionStatus.FAILED, note=str(exc)[:500], closed_at=now)
            await self.notifier.notify(
                NotificationKind.ORDER_FAILED,
                f"Order rejected: {side} {quantity} {symbol}",
                str(exc)[:1000],
                payload={"position_id": pos.id, "tag": tag},
            )
            return EntryResult(pos, "ORDER_FAILED", str(exc)[:300])

        await self.update(pos, status=PositionStatus.PENDING_FILL, entry_order_id=order_id)
        state = await self.wait_for_fill(order_id)
        return await self.apply_entry_state(pos, state)

    async def apply_entry_state(self, pos: Position, state: OrderState) -> EntryResult:
        if state.status == DONE_ORDER:
            await self.update(
                pos,
                status=PositionStatus.OPEN,
                entry_price=state.average_price or pos.last_price,
                opened_at=self.clock.now(),
            )
            await self._notify_open(pos, paper=False)
            await self.protect(pos, first=True)
            return EntryResult(pos, "ORDER_PLACED")
        if state.status in DEAD_ORDER:
            await self.update(pos, status=PositionStatus.FAILED, note=state.message, closed_at=self.clock.now())
            await self.notifier.notify(
                NotificationKind.ORDER_FAILED,
                f"Order {state.status.lower()}: {pos.side} {pos.quantity} {pos.symbol}",
                state.message or "",
                payload={"position_id": pos.id, "order_id": pos.entry_order_id},
            )
            return EntryResult(pos, "ORDER_FAILED", f"{state.status}: {state.message or ''}"[:300])
        return EntryResult(pos, "ORDER_PLACED", "AWAITING_FILL")

    # -- exits ------------------------------------------------------------------------
    async def close_position(self, pos: Position, reason: str, ltp: float | None, decision_id: int | None = None) -> None:
        now = self.clock.now()
        if pos.is_paper:
            price = ltp or pos.last_price
            await self.update(
                pos,
                status=PositionStatus.CLOSED,
                exit_price=price,
                exit_reason=reason,
                exit_decision_id=decision_id,
                realized_pnl=pnl(pos.side, pos.entry_price, price, pos.quantity),
                closed_at=now,
            )
            await self._notify_closed(pos)
            return
        quantity = await self.release_stop(pos)
        if not quantity:
            return  # the stop filled first, or it is still live: never have two exit orders
        tag = exit_tag(pos.id)
        side = "SELL" if pos.side == "BUY" else "BUY"
        await self.update(
            pos,
            status=PositionStatus.EXIT_PENDING,
            exit_tag=tag,
            exit_reason=reason,
            exit_decision_id=decision_id,
        )
        try:
            order_id = await self.broker.place_order(self._order(pos.symbol, side, quantity, pos.product, tag))
        except GatewayError as exc:
            if exc.unknown_outcome:
                await self.update(pos, note=f"exit outcome unknown: {exc}"[:500])
                return  # reconciled by exit tag on the next run
            await self.update(pos, status=PositionStatus.OPEN, exit_tag=None, exit_reason=None, note=str(exc)[:500])
            await self.notifier.notify(
                NotificationKind.EXIT_FAILED,
                f"Exit order rejected: {pos.symbol}",
                f"Could not close position {pos.id} ({reason}): {exc}. Will retry in the next run.",
                severity="CRITICAL",
                payload={"position_id": pos.id},
            )
            return
        await self.update(pos, exit_order_id=order_id)
        await self.apply_exit_state(pos, await self.wait_for_fill(order_id))

    async def apply_exit_state(self, pos: Position, state: OrderState) -> None:
        if state.status == DONE_ORDER:
            price = state.average_price or pos.last_price
            await self.update(
                pos,
                status=PositionStatus.CLOSED,
                exit_price=price,
                closed_at=self.clock.now(),
                realized_pnl=pnl(pos.side, pos.entry_price, price, pos.quantity),
            )
            await self._notify_closed(pos)
        elif state.status in DEAD_ORDER:
            await self.update(
                pos,
                status=PositionStatus.OPEN,
                exit_tag=None,
                exit_order_id=None,
                exit_reason=None,
                note=f"exit {state.status}: {state.message}"[:500],
            )
            await self.notifier.notify(
                NotificationKind.EXIT_FAILED,
                f"Exit order {state.status.lower()}: {pos.symbol}",
                f"{state.message or ''} Position {pos.id} stays open; exit will be retried.",
                severity="CRITICAL",
                payload={"position_id": pos.id},
            )

    # -- stop-loss order at the broker ------------------------------------------------
    async def protect(self, pos: Position, *, first: bool = False) -> None:
        """Make sure a live OPEN position has its stop-loss order at the broker. Never raises: if it
        fails, the price check every few minutes still covers the trade, and this is tried again."""
        if pos.is_paper or pos.status != PositionStatus.OPEN or pos.stop_order_id or not self.s.broker_stop_orders:
            return
        tag = stop_tag(pos.id)
        try:
            if not first:  # an earlier attempt may have reached the broker without an answer
                live = [o for o in await self.broker.orders() if o.get("tag") == tag and not _is_final(o.get("status"))]
                if live:
                    await self.update(pos, stop_order_id=str(live[-1]["order_id"]))
                    return
            side = "SELL" if pos.side == "BUY" else "BUY"
            order = self._order(pos.symbol, side, pos.quantity, pos.product, tag)
            trigger = on_tick(pos.stop_loss, await self.broker.tick_size(pos.symbol), pos.side)
            order_id = await self.broker.place_order({**order, "order_type": "SL-M", "trigger_price": trigger})
        except GatewayError as exc:
            await self._stop_problem(pos, str(exc))
            return
        await self.update(pos, stop_order_id=order_id)
        await self.sync_stop(pos)

    async def sync_stop(self, pos: Position) -> OrderState:
        """Look the stop order up: closes the position if it has filled, forgets it if it is dead."""
        try:
            state = latest_order_state(await self.broker.order_history(pos.stop_order_id))
        except GatewayError as exc:
            # Yesterday's day order is gone from today's order book: it lapsed at the close.
            try:
                known = any(str(o.get("order_id")) == pos.stop_order_id for o in await self.broker.orders())
            except GatewayError:
                known = True
            state = OrderState(None if known else "EXPIRED", message=str(exc))
        if state.status == DONE_ORDER:
            price = state.average_price or pos.stop_loss
            await self.update(
                pos,
                status=PositionStatus.CLOSED,
                exit_price=price,
                exit_reason="STOP_LOSS",
                exit_tag=stop_tag(pos.id),
                exit_order_id=pos.stop_order_id,
                closed_at=self.clock.now(),
                realized_pnl=pnl(pos.side, pos.entry_price, price, pos.quantity),
            )
            await self._notify_closed(pos)
        elif _is_final(state.status):
            await self.update(pos, stop_order_id=None)
            if state.status == "REJECTED":
                await self._stop_problem(pos, state.message or "rejected")
        return state

    async def release_stop(self, pos: Position) -> int:
        """Cancel the stop order before closing. Returns the shares still to sell or buy back;
        0 = do not send an exit now (the stop has filled, or is not confirmed cancelled)."""
        if not pos.stop_order_id:
            return pos.quantity
        try:
            await self.broker.cancel_order(pos.stop_order_id)
        except GatewayError as exc:
            log.warning("cancel stop of %s position %s: %s", pos.symbol, pos.id, exc)  # it may just have filled
        deadline = asyncio.get_running_loop().time() + self.s.order_fill_wait_seconds
        while True:
            state = await self.sync_stop(pos)
            if pos.status != PositionStatus.OPEN:
                return 0
            if pos.stop_order_id is None:
                if state.filled:
                    # Only what is left may be closed (or protected again): more would open a reverse trade.
                    note = f"stop order filled {state.filled} of {pos.quantity} before it was cancelled; P&L covers the rest"
                    await self.update(pos, quantity=pos.quantity - state.filled, note=note)
                return pos.quantity
            if asyncio.get_running_loop().time() >= deadline:
                break
            await asyncio.sleep(0.5)
        await self.notifier.notify(
            NotificationKind.EXIT_FAILED,
            f"Could not cancel the stop order of {pos.symbol}",
            f"Position {pos.id} is not closed yet: its stop order {pos.stop_order_id} is still live. Will retry.",
            severity="CRITICAL",
            payload={"position_id": pos.id},
        )
        return 0

    async def move_stop(self, pos: Position, stop_loss: float) -> None:
        await self.update(pos, stop_loss=stop_loss)
        if not pos.stop_order_id:
            return
        try:
            trigger = on_tick(stop_loss, await self.broker.tick_size(pos.symbol), pos.side)
            await self.broker.modify_order(pos.stop_order_id, {"trigger_price": trigger})
        except GatewayError as exc:
            # The order stays at the older, looser stop; the regular price check uses the new one.
            log.warning("could not move the stop order of %s position %s: %s", pos.symbol, pos.id, exc)

    async def _stop_problem(self, pos: Position, why: str) -> None:
        await self.notifier.notify(
            NotificationKind.STOP_ORDER_FAILED,
            f"No stop-loss order at the broker for {pos.symbol}",
            f"Position {pos.id}: {why[:500]}. Only this service's own price check protects it; will retry.",
            severity="CRITICAL",
            payload={"position_id": pos.id},
            dedupe_key=f"stop-order:{pos.id}:{self.clock.now():%Y-%m-%d-%H}",
        )

    # -- helpers --------------------------------------------------------------------
    async def update(self, pos: Position, **values: Any) -> None:
        values["updated_at"] = self.clock.now()
        async with self.sessionmaker() as s, s.begin():
            row = await s.get(Position, pos.id)
            for k, v in values.items():
                setattr(row, k, v)
                setattr(pos, k, v)
        if "status" in values or "stop_loss" in values:
            keys = (
                "side",
                "product",
                "quantity",
                "is_paper",
                "entry_price",
                "stop_loss",
                "target",
                "exit_price",
                "exit_reason",
                "realized_pnl",
                "note",
            )
            log_event(
                "trade.status" if "status" in values else "trade.stop_moved",
                status=pos.status,
                message=pos.exit_reason or pos.note,
                symbol=pos.symbol,
                position_id=pos.id,
                decision_id=pos.entry_decision_id,
                **{k: getattr(pos, k) for k in keys},
            )

    async def _notify_open(self, pos: Position, paper: bool) -> None:
        await self.notifier.notify(
            NotificationKind.POSITION_OPENED,
            f"{'[PAPER] ' if paper else ''}{pos.side} {pos.quantity} {pos.symbol} ({pos.product}) @ {pos.entry_price}",
            f"SL {pos.stop_loss} / target {pos.target}. Thesis: {(pos.thesis or '')[:500]}",
            severity="INFO",
            payload={"position_id": pos.id},
        )

    async def _notify_closed(self, pos: Position) -> None:
        await self.notifier.notify(
            NotificationKind.POSITION_CLOSED,
            f"{'[PAPER] ' if pos.is_paper else ''}Closed {pos.symbol} ({pos.exit_reason}) P&L {pos.realized_pnl}",
            f"Entry {pos.entry_price}, exit {pos.exit_price}, qty {pos.quantity}.",
            severity="INFO",
            payload={"position_id": pos.id},
        )


def minutes_held(pos: Position, now) -> float:
    opened = as_utc(pos.opened_at) or as_utc(pos.created_at)
    return (now - opened).total_seconds() / 60 if opened else 0.0
