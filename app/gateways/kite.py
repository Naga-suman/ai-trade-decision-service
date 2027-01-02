"""BrokerGateway: quotes, account and orders from kite-connect-analysis.
(Technical analysis comes from analysis-service: app/gateways/analysis.py.)

Reads are retried on network errors / 5xx. Order placement is NEVER retried
automatically (a retry could place the order twice); unknown outcomes are
reconciled later by tag.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any, Protocol

import httpx

log = logging.getLogger(__name__)


class GatewayError(Exception):
    def __init__(self, message: str, *, status_code: int | None = None, unknown_outcome: bool = False) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.unknown_outcome = unknown_outcome  # True when an order may or may not have been placed


class BrokerGateway(Protocol):
    async def quote(self, symbol: str) -> dict[str, Any]: ...
    async def positions(self) -> list[dict[str, Any]]: ...
    async def holdings(self) -> list[dict[str, Any]]: ...
    async def margins(self) -> dict[str, Any]: ...
    async def orders(self) -> list[dict[str, Any]]: ...
    async def order_history(self, order_id: str) -> list[dict[str, Any]]: ...
    async def place_order(self, order: dict[str, Any]) -> str: ...
    async def modify_order(self, order_id: str, changes: dict[str, Any]) -> None: ...
    async def cancel_order(self, order_id: str) -> None: ...
    async def tick_size(self, symbol: str) -> float: ...
    async def order_charges(self, orders: list[dict[str, Any]]) -> list[dict[str, Any]]: ...
    async def health(self) -> bool: ...


class KiteGateway:
    def __init__(
        self,
        base_url: str,
        api_key: str,
        exchange: str = "NSE",
        timeout: float = 20.0,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        self.exchange = exchange
        self._ticks: dict[str, float] = {}
        headers = {"X-API-Key": api_key} if api_key else {}
        self._client = client or httpx.AsyncClient(base_url=base_url.rstrip("/"), headers=headers, timeout=timeout)
        if client is not None:
            self._client.headers.update(headers)

    async def aclose(self) -> None:
        await self._client.aclose()

    async def _get(self, path: str, params: Any = None) -> Any:
        last: Exception | None = None
        for attempt in range(3):
            try:
                resp = await self._client.get(path, params=params)
            except httpx.HTTPError as exc:
                last = exc
            else:
                if resp.status_code < 500:
                    if resp.status_code >= 400:
                        raise GatewayError(f"GET {path} -> {resp.status_code}: {resp.text[:300]}", status_code=resp.status_code)
                    return resp.json()
                last = GatewayError(f"GET {path} -> {resp.status_code}: {resp.text[:300]}", status_code=resp.status_code)
            await asyncio.sleep(0.5 * (attempt + 1))
        raise GatewayError(f"GET {path} failed: {last}")

    # -- market data ---------------------------------------------------------------
    async def quote(self, symbol: str) -> dict[str, Any]:
        key = f"{self.exchange}:{symbol}"
        data = await self._get("/market/quote", [("i", key)])
        q = data.get(key) if isinstance(data, dict) else None
        if not q or not q.get("last_price"):
            raise GatewayError(f"no quote for {key}")
        return q

    # -- account -----------------------------------------------------------------------
    async def positions(self) -> list[dict[str, Any]]:
        return await self._get("/portfolio/positions")

    async def holdings(self) -> list[dict[str, Any]]:
        return await self._get("/portfolio/holdings")

    async def margins(self) -> dict[str, Any]:
        return await self._get("/user/margins", {"segment": "equity"})

    async def orders(self) -> list[dict[str, Any]]:
        return await self._get("/orders")

    async def order_history(self, order_id: str) -> list[dict[str, Any]]:
        return await self._get(f"/orders/{order_id}/history")

    async def place_order(self, order: dict[str, Any]) -> str:
        try:
            resp = await self._client.post("/orders/place", json=order)
        except (httpx.TimeoutException, httpx.NetworkError) as exc:
            raise GatewayError(f"place order outcome unknown: {exc}", unknown_outcome=True) from exc
        if resp.status_code >= 500 and resp.status_code not in (502, 503):
            # kite-connect-analysis: 502 = Kite rejected it, 503 = refused before sending.
            # Anything else (500 timeout/connection loss, 504...) means the broker may have it.
            raise GatewayError(
                f"place order -> {resp.status_code}: {resp.text[:300]}", status_code=resp.status_code, unknown_outcome=True
            )
        if resp.status_code >= 400:
            raise GatewayError(f"place order -> {resp.status_code}: {resp.text[:300]}", status_code=resp.status_code)
        order_id = resp.json().get("order_id")
        if not order_id:
            raise GatewayError("place order returned no order_id", unknown_outcome=True)
        return str(order_id)

    async def _change(self, method: str, order_id: str, **kwargs: Any) -> None:
        path = f"/orders/regular/{order_id}"
        try:
            resp = await self._client.request(method, path, **kwargs)
        except httpx.HTTPError as exc:
            raise GatewayError(f"{method} {path} outcome unknown: {exc}", unknown_outcome=True) from exc
        if resp.status_code >= 400:
            raise GatewayError(f"{method} {path} -> {resp.status_code}: {resp.text[:300]}", status_code=resp.status_code)

    async def modify_order(self, order_id: str, changes: dict[str, Any]) -> None:
        await self._change("PUT", order_id, json=changes)

    async def cancel_order(self, order_id: str) -> None:
        await self._change("DELETE", order_id)

    async def tick_size(self, symbol: str) -> float:
        """The stock's price step; a trigger price that is not a multiple of it is rejected."""
        if symbol not in self._ticks:
            rows = await self._get("/instruments", {"q": symbol, "exchange": self.exchange, "limit": 100})
            tick = next((r.get("tick_size") for r in rows if r.get("tradingsymbol") == symbol), None)
            if not tick:
                raise GatewayError(f"no tick size for {symbol}")
            self._ticks[symbol] = float(tick)
        return self._ticks[symbol]

    async def order_charges(self, orders: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """Kite's contract-note calculator: exact brokerage, STT, exchange, SEBI,
        stamp duty and GST for filled orders. A pure calculation, so safe to retry."""
        last: Exception | None = None
        for attempt in range(3):
            try:
                resp = await self._client.post("/margins/charges", json=orders)
            except httpx.HTTPError as exc:
                last = exc
            else:
                if resp.status_code < 500:
                    if resp.status_code >= 400:
                        raise GatewayError(f"charges -> {resp.status_code}: {resp.text[:300]}", status_code=resp.status_code)
                    data = resp.json()
                    if not isinstance(data, list):
                        raise GatewayError("charges response is not a list")
                    return data
                last = GatewayError(f"charges -> {resp.status_code}: {resp.text[:300]}", status_code=resp.status_code)
            await asyncio.sleep(0.5 * (attempt + 1))
        raise GatewayError(f"charges failed: {last}")

    async def health(self) -> bool:
        try:
            resp = await self._client.get("/user/profile")
            return resp.status_code < 500
        except httpx.HTTPError:
            return False


def available_funds(margins: dict[str, Any]) -> float:
    """Cash this account can use for equity, from Kite's margins payload."""
    for key in ("net",):
        if isinstance(margins.get(key), int | float):
            return float(margins[key])
    avail = margins.get("available") or {}
    for key in ("live_balance", "cash"):
        if isinstance(avail.get(key), int | float):
            return float(avail[key])
    raise GatewayError("margins payload has no usable funds figure")


def spread_pct(quote: dict[str, Any]) -> float | None:
    """Gap between the best buy and sell price, % of the middle. None when the quote has no order book;
    infinite when one side is empty (locked at a circuit limit)."""
    depth = quote.get("depth")
    if not depth:
        return None
    bid, ask = _best(depth, "buy"), _best(depth, "sell")
    if not bid or not ask:
        return float("inf")
    return round((ask - bid) / ((ask + bid) / 2) * 100, 3)


def crossing_price(quote: dict[str, Any], side: str) -> float:
    """What a market order would really pay or get: the best sell price for a BUY, the best buy price
    for a SELL. Paper trades use it, so their results include the spread."""
    return _best(quote.get("depth") or {}, "sell" if side == "BUY" else "buy") or float(quote["last_price"])


def day_change_pct(quote: dict[str, Any]) -> float | None:
    prev = (quote.get("ohlc") or {}).get("close")
    return round((float(quote["last_price"]) - prev) / prev * 100, 2) if prev else None


def _best(depth: dict[str, Any], side: str) -> float | None:
    rows = depth.get(side) or []
    return float(rows[0].get("price") or 0) or None if rows else None
