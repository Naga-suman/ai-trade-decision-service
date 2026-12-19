"""The analysis-service client (parallel calls, failures, freshness) and how its answer decides a trade."""

from __future__ import annotations

import asyncio
import json
import time
from datetime import date, datetime, timedelta

import httpx
import pytest
from sqlalchemy import select

from app.gateways.analysis import ENTRY_CALLS, AnalysisServiceClient, futures_contracts
from app.gateways.kite import GatewayError
from app.models import AlertTicker, Decision, TickerStatus
from tests.conftest import MON_10_00_IST, alert, buy, scan, signals

DELAY = 0.2


class FakeService:
    """HTTP stand-in: every answer takes DELAY seconds."""

    def __init__(self, last_candle: datetime) -> None:
        self.calls: list[tuple[str, dict]] = []
        self.broken: dict[str, int] = {}  # path -> status code
        self.slow: dict[str, float] = {}  # path -> seconds
        self.last_candle = last_candle

    async def __call__(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path.removeprefix("/api/v1")
        self.calls.append((path, json.loads(request.content) if request.content else dict(request.url.params)))
        assert request.headers["x-api-key"] == "secret"
        delay = self.slow.get(path, DELAY)
        if delay > request.extensions["timeout"]["read"]:
            raise httpx.ReadTimeout("slow", request=request)
        await asyncio.sleep(delay)
        if path in self.broken:
            return httpx.Response(self.broken[path], json={"detail": "no"})
        if path == "/analysis/scan-by-symbol":
            return httpx.Response(200, json={**scan(), "candles": [{"timestamp": self.last_candle.isoformat(), "close": 1}]})
        return httpx.Response(200, json=signals() if path == "/analyze" else {"output": {}, "results": {}})

    def count(self, path: str) -> int:
        return sum(1 for p, _ in self.calls if p == path)


@pytest.fixture
def now(container):
    return container.calendar.local(MON_10_00_IST)


@pytest.fixture
def service(now):
    return FakeService(now - timedelta(minutes=15))


@pytest.fixture
def client(settings, service):
    settings.service_api_key = "secret"
    http = httpx.AsyncClient(transport=httpx.MockTransport(service), base_url="http://analysis/api/v1")
    return AnalysisServiceClient(settings, http)


async def test_all_calls_run_at_the_same_time(client, service, now):
    started = time.perf_counter()
    result = await client.analyze_stock("INFY", now)
    took = time.perf_counter() - started
    assert set(result.results) == set(ENTRY_CALLS) and result.unavailable == {}
    assert len(service.calls) == 9  # 7 for the stock, 2 for the market
    assert took < 3 * DELAY  # one after the other would be 9 x DELAY
    body = next(b for p, b in service.calls if p == "/analyze" and b["interval"] == "15minute")
    assert body["symbol"] == "NSE:INFY" and body["calculators"][0]["id"] == "technical_checklist"


async def test_market_analysis_is_shared_between_stocks(client, service, now):
    await asyncio.gather(client.analyze_stock("INFY", now), client.analyze_stock("TCS", now))
    await client.analyze_stock("WIPRO", now)
    assert service.count("/breadth") == 1 and service.count("/dow/confirm") == 1 and service.count("/analyze") == 9


async def test_extras_may_fail_but_required_calls_may_not(client, service, now):
    service.broken = {"/futures/summary": 404, "/breadth": 422}
    result = await client.analyze_stock("INFY", now)
    assert set(result.unavailable) == {"futures"} and set(result.get("market")) == {"dow"}

    service.broken = {"/analyze": 422}
    with pytest.raises(GatewayError, match="422"):
        await client.analyze_stock("INFY", now)


async def test_slow_market_analysis_is_left_out_and_ready_for_the_next_stock(client, service, settings, now):
    settings.analysis_extra_timeout_seconds = 0.3
    service.slow = {"/breadth": 0.5}
    first = await client.analyze_stock("INFY", now)
    assert set(first.unavailable) == {"market"}
    await asyncio.sleep(0.3)
    assert (await client.analyze_stock("TCS", now)).get("market") is not None
    assert service.count("/breadth") == 1


async def test_old_candles_are_refused(client, service, now):
    service.last_candle = now - timedelta(days=3)  # Friday's close on Monday morning
    with pytest.raises(GatewayError, match="out of date"):
        await client.analyze_stock("INFY", now)


async def test_a_restarting_service_is_tried_again_but_a_timeout_is_not(client, service, settings, now):
    service.broken = {"/analysis/scan-by-symbol": 503}
    with pytest.raises(GatewayError, match="503"):
        await client.candles("INFY", "5minute", now.date())
    assert service.count("/analysis/scan-by-symbol") == 2
    service.slow = {"/analysis/scan-by-symbol": 999}
    with pytest.raises(GatewayError, match="no answer"):
        await client.candles("INFY", "5minute", now.date())
    assert service.count("/analysis/scan-by-symbol") == 3


def test_futures_contracts_roll_after_the_last_tuesday():
    assert futures_contracts("INFY", date(2026, 12, 14)) == ["NFO:INFY26DECFUT", "NFO:INFY27JANFUT"]
    assert futures_contracts("INFY", date(2026, 12, 29)) == ["NFO:INFY26DECFUT", "NFO:INFY27JANFUT"]  # expiry day
    assert futures_contracts("INFY", date(2026, 12, 30)) == ["NFO:INFY27JANFUT", "NFO:INFY27FEBFUT"]


# ------------------------------------------------------------------ the analysis decides


async def evaluate(container, panel):
    panel.answers = [buy()] * 3
    aid = await container.intake.store(alert(1), source="STREAM")
    await container.evaluator.dispatch()
    async with container.sessionmaker() as s:
        ticker = await s.scalar(select(AlertTicker).where(AlertTicker.alert_id == aid))
        return ticker, await s.get(Decision, ticker.decision_id) if ticker.decision_id else None


async def test_trade_goes_ahead_when_the_analysis_agrees(container, panel, analysis):
    ticker, decision = await evaluate(container, panel)
    assert ticker.status == TickerStatus.DRY_RUN
    assert analysis.requests == [("INFY", ENTRY_CALLS)]
    assert decision.prompt_version == "v2" and decision.market_context["analysis"]["intraday_15m"]["up_share"] == 0.75
    assert "signals_up" in panel.calls[0][1]  # the AI models see the analysis


async def test_trade_against_the_analysis_is_rejected(container, panel, analysis, broker):
    analysis.answers["signals_15m"] = signals(up=2, down=6)
    ticker, decision = await evaluate(container, panel)
    assert (ticker.status, ticker.status_reason) == (TickerStatus.REJECTED_RISK, "ANALYSIS_DISAGREES")
    check = next(c for c in decision.risk_result["checks"] if c["rule"] == "ANALYSIS_DISAGREES")
    assert check["value"] == 0.25 and broker.orders_placed == []


async def test_no_signals_means_no_trade_and_no_ai_call(container, panel, analysis):
    analysis.fail = {"signals_15m"}
    ticker, _ = await evaluate(container, panel)
    assert ticker.status == TickerStatus.DATA_UNAVAILABLE and panel.calls == []
    assert ticker.status_reason.startswith("INDICATORS_UNAVAILABLE")
