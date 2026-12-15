"""BrokerGateway: everything this service needs from kite-connect-analysis.

Reads are retried on network errors / 5xx. Order placement is NEVER retried
automatically (a retry could place the order twice); unknown outcomes are
reconciled later by tag.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import date, timedelta
from typing import Any, Protocol

import httpx

log = logging.getLogger(__name__)


class GatewayError(Exception):
    def __init__(self, message: str, *, status_code: int | None = None, unknown_outcome: bool = False) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.unknown_outcome = unknown_outcome  # True when an order may or may not have been placed


class BrokerGateway(Protocol):
    async def scan(self, symbol: str, interval: str, days: int, include_candles: bool = True) -> dict[str, Any]: ...
    async def quote(self, symbol: str) -> dict[str, Any]: ...
    async def positions(self) -> list[dict[str, Any]]: ...
    async def holdings(self) -> list[dict[str, Any]]: ...
    async def margins(self) -> dict[str, Any]: ...
    async def orders(self) -> list[dict[str, Any]]: ...
    async def order_history(self, order_id: str) -> list[dict[str, Any]]: ...
    async def place_order(self, order: dict[str, Any]) -> str: ...
    async def order_charges(self, orders: list[dict[str, Any]]) -> list[dict[str, Any]]: ...
    async def candles(self, symbol: str, interval: str, day: date) -> list[dict[str, Any]]: ...
    async def health(self) -> bool: ...


class KiteAnalysisGateway:
    def __init__(
        self,
        base_url: str,
        api_key: str,
        exchange: str = "NSE",
        timeout: float = 20.0,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        self.exchange = exchange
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
    async def scan(self, symbol: str, interval: str, days: int, include_candles: bool = True) -> dict[str, Any]:
        today = date.today()
        return await self._get(
            "/analysis/scan-by-symbol",
            {
                "symbol": f"{self.exchange}:{symbol}",
                "interval": interval,
                "from_date": (today - timedelta(days=days)).isoformat(),
                "to_date": today.isoformat(),
                "include_candles": str(include_candles).lower(),
            },
        )

    async def candles(self, symbol: str, interval: str, day: date) -> list[dict[str, Any]]:
        """Raw candles up to and including `day` (a few days before it are included so the
        analysis endpoint has enough history; callers keep the ones they need)."""
        data = await self._get(
            "/analysis/scan-by-symbol",
            {
                "symbol": f"{self.exchange}:{symbol}",
                "interval": interval,
                "from_date": (day - timedelta(days=5)).isoformat(),
                "to_date": day.isoformat(),
                "include_candles": "true",
            },
        )
        return list((data or {}).get("candles") or [])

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
