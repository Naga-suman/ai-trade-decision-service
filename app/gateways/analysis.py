"""AnalysisGateway: every stock and market analysis this service uses, from analysis-service.

``analyze_stock`` sends all the calls for one stock at the same time, so it takes as long
as the slowest call, not the sum:

    scan_15m, scan_day          GET  /analysis/scan-by-symbol   indicators, classic patterns, candles
    signals_15m, signals_day    POST /analyze                   Murphy checklist and trend signals
    levels_5m                   POST /analyze                   pivots and market profile
    relative_strength           POST /intermarket               the stock against the index
    futures                     POST /futures/summary           open interest (F&O stocks only)
    market                      POST /dow/confirm + /breadth    shared by all stocks, cached

The calls named in ``required`` must succeed. The others are extras: when one fails or is
slow, the analysis goes on without it and names it in ``unavailable``.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Coroutine
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from typing import Any, Protocol

import httpx

from app.activity import log_event
from app.config import Settings
from app.gateways.kite import GatewayError

log = logging.getLogger(__name__)

ENTRY_CALLS = ("scan_15m", "scan_day", "signals_15m", "signals_day", "levels_5m", "relative_strength", "futures", "market")
CORE_CALLS = ("scan_15m", "scan_day", "signals_15m", "signals_day")  # worth waiting for a first-time history download

# The checklist runs 21 calculators itself. These add the signals it does not ask for.
_TREND = [
    {"id": i}
    for i in (
        "supertrend", "keltner_channels", "adaptive_ma", "demand_index", "trend_regime", "bollinger_signals",
        "trade_plan", "data_quality",
    )
]  # fmt: skip
SIGNALS_15M = [
    # The skipped ones need months of 1-minute candles and say little about a trade of a few hours.
    {
        "id": "technical_checklist",
        "params": {"skip": ["long_term_view", "elliott_waves", "fibonacci_targets", "dominant_cycle", "open_interest"]},
    },
    *_TREND,
]
SIGNALS_DAY = [{"id": "technical_checklist"}, {"id": "dow_theory"}, {"id": "weekly_rule"}, *_TREND]
LEVELS_5M = [
    {"id": "intraday_pivots", "params": {"days": 2}},
    {"id": "market_profile", "params": {"days": 2, "composite_days": 2}},
]


async def together(*work: Coroutine[Any, Any, Any]) -> list[Any]:
    """Run everything at the same time; the first failure cancels the rest and is raised as it is."""
    try:
        async with asyncio.TaskGroup() as tg:
            tasks = [tg.create_task(w) for w in work]
    except ExceptionGroup as group:
        raise group.exceptions[0] from group
    return [t.result() for t in tasks]


@dataclass
class StockAnalysis:
    results: dict[str, dict[str, Any]] = field(default_factory=dict)  # call name -> response
    unavailable: dict[str, str] = field(default_factory=dict)  # call name -> why it is missing

    def get(self, name: str) -> dict[str, Any] | None:
        return self.results.get(name)


class AnalysisGateway(Protocol):
    async def analyze_stock(
        self,
        symbol: str,
        now: datetime,
        calls: tuple[str, ...] = ENTRY_CALLS,
        required: tuple[str, ...] = ("scan_15m", "signals_15m"),
        limit: float | None = None,
    ) -> StockAnalysis: ...
    async def candles(self, symbol: str, interval: str, day: date) -> list[dict[str, Any]]: ...
    async def health(self) -> bool: ...


def futures_contracts(symbol: str, day: date) -> list[str]:
    """The nearest two monthly contracts, e.g. NFO:INFY26DECFUT. NSE contracts expire on the month's last Tuesday."""

    def next_month(d: date) -> date:
        return (d.replace(day=1) + timedelta(days=32)).replace(day=1)

    last = next_month(day) - timedelta(days=1)
    expiry = last - timedelta(days=(last.weekday() - 1) % 7)
    first = day.replace(day=1) if day <= expiry else next_month(day)
    return [f"NFO:{symbol}{m:%y}{m:%b}FUT".upper() for m in (first, next_month(first))]


def _without_candles(response: dict[str, Any]) -> dict[str, Any]:
    """For the activity log: raw candles are already in the gateway's tables."""
    if "candles" not in response:
        return response
    candles = response["candles"] or []
    return {**response, "candles": f"{len(candles)} candles", "last_candle": candles[-1] if candles else None}


class AnalysisServiceClient:
    def __init__(self, settings: Settings, client: httpx.AsyncClient | None = None) -> None:
        self.s = settings
        headers = {"X-API-Key": settings.service_api_key} if settings.service_api_key else {}
        self._client = client or httpx.AsyncClient(base_url=settings.analysis_api_url.rstrip("/") + "/api/v1")
        self._client.headers.update(headers)
        self._market: tuple[float, dict[str, Any]] | None = None
        self._market_task: asyncio.Task[dict[str, Any]] | None = None

    async def aclose(self) -> None:
        if self._market_task:
            self._market_task.cancel()
        await self._client.aclose()

    async def _call(self, method: str, path: str, limit: float, **kwargs: Any) -> Any:
        """One request, repeated once if the service is down or restarting. A timeout is not
        repeated: analysis-service keeps downloading history, so a later attempt finds it."""
        for last_try in (False, True):
            try:
                resp = await self._client.request(method, path, timeout=limit, **kwargs)
            except httpx.TimeoutException as exc:
                raise GatewayError(f"analysis-service {path}: no answer in {limit:g}s") from exc
            except httpx.HTTPError as exc:
                error = GatewayError(f"analysis-service {path}: {type(exc).__name__}: {exc}")
            else:
                if resp.status_code < 400:
                    return resp.json()
                error = GatewayError(
                    f"analysis-service {path} -> {resp.status_code}: {resp.text[:300]}", status_code=resp.status_code
                )
                if resp.status_code < 500:
                    raise error
            if last_try:
                raise error
            await asyncio.sleep(0.5)

    # -- one stock ---------------------------------------------------------------------
    async def _scan(self, symbol: str, interval: str, start: date, end: date, limit: float) -> dict[str, Any]:
        params = {
            "symbol": symbol,
            "interval": interval,
            "from_date": start.isoformat(),
            "to_date": end.isoformat(),
            "include_candles": "true",
        }
        return await self._call("GET", "/analysis/scan-by-symbol", limit, params=params)

    async def _analyze(self, symbol: str, interval: str, calculators: list[dict], limit: float) -> dict[str, Any]:
        # bars=1: each calculator's own warm-up is added by the service
        body = {"symbol": symbol, "interval": interval, "bars": 1, "calculators": calculators}
        return await self._call("POST", "/analyze", limit, json=body)

    def _request(self, name: str, symbol: str, today: date, limit: float):
        full = f"{self.s.exchange}:{symbol}"
        match name:
            case "scan_15m":
                return self._scan(full, "15minute", today - timedelta(days=self.s.intraday_scan_days), today, limit)
            case "scan_day":
                return self._scan(full, "day", today - timedelta(days=self.s.daily_scan_days), today, limit)
            case "signals_15m":
                return self._analyze(full, "15minute", SIGNALS_15M, limit)
            case "signals_day":
                return self._analyze(full, "day", SIGNALS_DAY, limit)
            case "levels_5m":
                return self._analyze(full, "5minute", LEVELS_5M, limit)
            case "relative_strength":
                index = self.s.benchmark_symbol
                return self._call("POST", "/intermarket", limit, json={"symbols": [full, index], "benchmark": index})
            case "futures":
                body = {"symbols": futures_contracts(symbol, today), "calculators": [{"id": "open_interest"}], "bars": 60}
                return self._call("POST", "/futures/summary", limit, json=body)
            case "market":
                return self.market(limit)
        raise ValueError(f"unknown analysis call {name!r}")

    async def analyze_stock(
        self,
        symbol: str,
        now: datetime,
        calls: tuple[str, ...] = ENTRY_CALLS,
        required: tuple[str, ...] = ("scan_15m", "signals_15m"),
        limit: float | None = None,
    ) -> StockAnalysis:
        """All ``calls`` at once. Raises GatewayError as soon as a required one fails."""
        out = StockAnalysis()
        started = time.perf_counter()

        async def run(name: str) -> None:
            seconds = limit or (self.s.analysis_timeout_seconds if name in CORE_CALLS else self.s.analysis_extra_timeout_seconds)
            began, problem = time.perf_counter(), None
            try:
                result = await self._request(name, symbol, now.date(), seconds)
                if name == "scan_15m":
                    self._check_fresh(result, now)
                out.results[name] = result
            except GatewayError as exc:
                problem = str(exc)[:500]
                if name in required:
                    raise
                out.unavailable[name] = problem[:200]
            finally:
                log_event(
                    "analysis.call",
                    status="FAILED" if problem else "OK" if name in out.results else "CANCELLED",
                    message=problem,
                    symbol=symbol,
                    duration_ms=round((time.perf_counter() - began) * 1000),
                    call=name,
                    required=name in required,
                )

        failed = None
        try:
            await together(*(run(name) for name in calls))
        except GatewayError as exc:
            failed = str(exc)[:500]
            raise
        finally:
            log_event(
                "analysis.completed",
                status="FAILED" if failed else "PARTIAL" if out.unavailable else "OK",
                message=failed,
                symbol=symbol,
                duration_ms=round((time.perf_counter() - started) * 1000),
                calls=sorted(out.results),
                unavailable=out.unavailable,
                response={name: _without_candles(r) for name, r in out.results.items()} or None,
            )
        log.info(
            "analysis of %s: %d of %d calls in %.1fs%s",
            symbol,
            len(out.results),
            len(calls),
            time.perf_counter() - started,
            f"; missing {', '.join(out.unavailable)}" if out.unavailable else "",
        )
        return out

    def _check_fresh(self, scan: dict[str, Any], now: datetime) -> None:
        """Never decide on an old chart, e.g. when the gateway could not deliver today's candles."""
        candles = scan.get("candles") or []
        last = datetime.fromisoformat(candles[-1]["timestamp"]) if candles else None
        if last and last.tzinfo is None:
            last = last.replace(tzinfo=now.tzinfo)
        if last is None or now - last > timedelta(minutes=self.s.analysis_max_age_minutes):
            raise GatewayError(f"analysis is out of date: the last 15-minute candle is {last}")

    # -- the whole market ----------------------------------------------------------------
    async def market(self, limit: float) -> dict[str, Any]:
        """Dow Theory and breadth. One refresh serves every stock; it runs on in the background
        when it takes longer than ``limit``, so the next stock finds it ready."""
        if self._market and time.monotonic() - self._market[0] < self.s.analysis_market_ttl_seconds:
            return self._market[1]
        if self._market_task is None or self._market_task.done():
            self._market_task = asyncio.create_task(self._refresh_market(), name="market-analysis")
        done, _ = await asyncio.wait({self._market_task}, timeout=limit)
        if not done:
            raise GatewayError(f"market analysis still loading after {limit:g}s")
        return self._market_task.result()

    async def _refresh_market(self) -> dict[str, Any]:
        index = self.s.benchmark_symbol
        symbols = [f"{self.s.exchange}:{x}" for x in self.s.breadth_symbols]
        limit = self.s.analysis_timeout_seconds * 3
        parts = {
            "dow": self._call("POST", "/dow/confirm", limit, json={"symbols": self.s.dow_symbols}),
            "breadth": self._call("POST", "/breadth", limit, json={"symbols": symbols, "index": index}),
        }
        answers = await asyncio.gather(*parts.values(), return_exceptions=True)
        result: dict[str, Any] = {}
        for name, answer in zip(parts, answers, strict=True):
            if isinstance(answer, GatewayError):
                log.warning("market analysis: %s", answer)
            elif isinstance(answer, BaseException):
                raise answer
            else:
                result[name] = answer
        self._market = (time.monotonic(), result)
        return result

    # -- raw candles and health ------------------------------------------------------------
    async def candles(self, symbol: str, interval: str, day: date) -> list[dict[str, Any]]:
        """Raw candles up to and including `day` (a few days before it are included so the
        scan has enough history; callers keep the ones they need)."""
        limit = self.s.analysis_timeout_seconds
        data = await self._scan(f"{self.s.exchange}:{symbol}", interval, day - timedelta(days=5), day, limit)
        return list(data.get("candles") or [])

    async def health(self) -> bool:
        """True when it answers and accepts our key."""
        try:
            return (await self._client.get("/live/status", timeout=5)).status_code == 200
        except httpx.HTTPError:
            return False
