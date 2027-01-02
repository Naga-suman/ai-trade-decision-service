"""Shared fixtures: SQLite DB, fake broker, fake AI panel, controllable clock. No network, no Postgres."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import fakeredis.aioredis
import pytest
import pytest_asyncio
from pydantic import BaseModel, ValidationError

from app.ai.base import Vote, Voter
from app.config import Settings
from app.container import build_container
from app.db import create_engine
from app.gateways.analysis import ENTRY_CALLS, StockAnalysis
from app.gateways.kite import GatewayError
from app.market_calendar import Clock, MarketCalendar
from app.models import Base

# 2026-12-14 is a Monday. IST = UTC+05:30.
MON_10_00_IST = datetime(2026, 12, 14, 4, 30, tzinfo=UTC)
MON_08_00_IST = datetime(2026, 12, 14, 2, 30, tzinfo=UTC)
MON_09_00_IST = datetime(2026, 12, 14, 3, 30, tzinfo=UTC)
MON_09_21_IST = datetime(2026, 12, 14, 3, 51, tzinfo=UTC)
MON_15_16_IST = datetime(2026, 12, 14, 9, 46, tzinfo=UTC)
FRI_20_00_IST = datetime(2026, 12, 11, 14, 30, tzinfo=UTC)


class MutableClock(Clock):
    def __init__(self, now: datetime) -> None:
        self.current = now
        super().__init__(lambda: self.current)

    def set(self, now: datetime) -> None:
        self.current = now


def scan(atr: float = 4.0, vwap: float = 1000.0, candles: int = 30) -> dict[str, Any]:
    return {
        "instrument_token": 1,
        "interval": "15minute",
        "candle_count": candles,
        "indicators": {
            "rsi": 58.2,
            "atr": atr,
            "vwap": vwap,
            "ema_21": 995.0,
            "sma_50": 980.0,
            "macd": {"macd": 1.2, "signal": 0.8, "histogram": 0.4},
        },
        "candlestick_patterns": [
            {
                "name": "Bullish Engulfing",
                "direction": "bullish",
                "index": candles - 1,
                "confidence": 0.7,
                "category": "candlestick",
            }
        ],
        "chart_patterns": [],
        "harmonic_patterns": [],
        "candles": [
            {
                "timestamp": f"2026-12-14T09:{15 + i:02d}:00",
                "open": 1000,
                "high": 1005,
                "low": 995,
                "close": 1000 + i,
                "volume": 1000 + i,
            }
            for i in range(min(candles, 6))
        ],
    }


class FakeBroker:
    def __init__(self) -> None:
        self.ltp = 1000.0
        self.funds = 100_000.0
        self.fail: set[str] = set()
        self.orders_placed: list[dict[str, Any]] = []
        self.order_status = "COMPLETE"
        self.broker_positions: list[dict[str, Any]] = []
        self.broker_holdings: list[dict[str, Any]] = []
        self.order_book: list[dict[str, Any]] = []
        self.nifty_change_pct = 0.0
        self.depth: dict[str, Any] | None = None
        self.stops: dict[str, dict[str, Any]] = {}  # stop orders by id, as Kite's order book shows them
        self.forgotten: set[str] = set()  # order ids from an earlier day
        self.charge_requests: list[list[dict[str, Any]]] = []

    def _maybe_fail(self, name: str) -> None:
        if name in self.fail:
            raise GatewayError(f"{name} down")

    async def quote(self, symbol):
        self._maybe_fail("quote")
        if symbol == "NIFTY 50":
            return {"last_price": 25_000 * (1 + self.nifty_change_pct / 100), "ohlc": {"close": 25_000}}
        book = {"depth": self.depth} if self.depth else {}
        return book | {
            "last_price": self.ltp,
            "volume": 50_000,
            "ohlc": {"open": 990.0, "high": 1010.0, "low": 985.0, "close": 980.0},
        }

    async def positions(self):
        self._maybe_fail("positions")
        return self.broker_positions

    async def holdings(self):
        return self.broker_holdings

    async def margins(self):
        self._maybe_fail("margins")
        return {"net": self.funds, "available": {"cash": self.funds}}

    async def orders(self):
        self._maybe_fail("orders")
        return self.order_book + [o for i, o in self.stops.items() if i not in self.forgotten]

    async def order_history(self, order_id):
        if order_id in self.forgotten:
            raise GatewayError("unknown order", status_code=502)
        if order_id in self.stops:
            return [self.stops[order_id]]
        return [{"status": "OPEN"}, {"status": self.order_status, "average_price": self.ltp, "status_message": None}]

    async def place_order(self, order):
        self._maybe_fail("place_order")
        if order["order_type"] == "SL-M":
            self._maybe_fail("place_stop")
        self.orders_placed.append(order)
        order_id = f"OID{len(self.orders_placed)}"
        if order["order_type"] == "SL-M":
            self.stops[order_id] = {"order_id": order_id, "tag": order["tag"], "status": "TRIGGER PENDING"}
        return order_id

    async def modify_order(self, order_id, changes):
        self._maybe_fail("modify_order")
        self.stops[order_id].update(changes)

    async def cancel_order(self, order_id):
        self._maybe_fail("cancel_order")
        if self.stops[order_id]["status"] == "COMPLETE":
            raise GatewayError("order already complete", status_code=502)
        self.stops[order_id]["status"] = "CANCELLED"

    async def tick_size(self, symbol):
        return 0.05

    async def order_charges(self, orders):
        """Kite contract-note shape with fixed figures: 8.91 per order."""
        self._maybe_fail("order_charges")
        self.charge_requests.append(orders)
        return [
            {
                "tradingsymbol": o["tradingsymbol"],
                "transaction_type": o["transaction_type"],
                "charges": {
                    "brokerage": 5.0,
                    "transaction_tax": 2.5,
                    "transaction_tax_type": "stt",
                    "exchange_turnover_charge": 0.3,
                    "sebi_turnover_charge": 0.01,
                    "stamp_duty": 0.15,
                    "gst": {"igst": 0.95, "cgst": 0, "sgst": 0, "total": 0.95},
                    "total": 8.91,
                },
            }
            for o in orders
        ]

    async def health(self):
        return True


def signals(up: int = 6, down: int = 2) -> dict[str, Any]:
    """An analysis-service /analyze answer: the checklist leans ``up`` against ``down``, SuperTrend is up."""
    votes = {"up": [f"u{i}" for i in range(up - 1)], "down": [f"d{i}" for i in range(down)], "neutral": []}
    support = {"support": [{"low": 990.123456, "high": 992.0, "touches": 3}], "resistance": [], "inside": False}
    return {
        "results": {
            "technical_checklist": {"output": {"votes": votes, "5_support_resistance": support}, "error": None},
            "supertrend": {"output": {"value": 991.0, "direction": 1, "flipped": False}, "error": None},
            "keltner_channels": {"output": None, "error": "ValueError: needs at least 22 bars"},
        }
    }


class FakeAnalysis:
    """Stands in for analysis-service. ``fail``: call names that fail ("candles" for raw candles)."""

    def __init__(self) -> None:
        self.fail: set[str] = set()
        self.requests: list[tuple[str, tuple[str, ...]]] = []
        self.answers: dict[str, dict[str, Any]] = {
            "scan_15m": scan(),
            "scan_day": scan(),
            "signals_15m": signals(),
            "signals_day": signals(),
        }
        self.day_candles: dict[str, list[dict[str, Any]]] = {}  # symbol -> candles returned by candles()

    async def analyze_stock(self, symbol, now, calls=ENTRY_CALLS, required=("scan_15m", "signals_15m"), limit=None):
        self.requests.append((symbol, calls))
        out = StockAnalysis()
        for name in calls:
            if name in self.fail or name not in self.answers:
                if name in required:
                    raise GatewayError(f"{name} down")
                out.unavailable[name] = "down"
            else:
                out.results[name] = self.answers[name]
        return out

    async def candles(self, symbol, interval, day):
        if "candles" in self.fail:
            raise GatewayError("candles down")
        return self.day_candles.get(symbol) or day_path(day, [])

    async def health(self):
        return "health" not in self.fail


def day_path(day, path, start="10:00", flat=1000.0):
    """5-minute candles (Kite format, IST offset) from 09:15 to 15:25: flat until `start`, then one
    candle per (high, low, close) in `path`, then flat at the last close."""
    out, price = [], flat
    t = datetime(day.year, day.month, day.day, 9, 15)
    begin = datetime(day.year, day.month, day.day, *map(int, start.split(":")))
    steps = list(path)
    while t.hour < 15 or (t.hour == 15 and t.minute < 30):
        if t >= begin and steps:
            high, low, close = steps.pop(0)
            out.append(
                {"timestamp": t.isoformat() + "+05:30", "open": price, "high": high, "low": low, "close": close, "volume": 100}
            )
            price = close
        else:
            out.append(
                {"timestamp": t.isoformat() + "+05:30", "open": price, "high": price, "low": price, "close": price, "volume": 100}
            )
        t += timedelta(minutes=5)
    return out


class FakePanel:
    """Returns scripted answers; each answer dict becomes one voter's reply (None = abstain)."""

    def __init__(self) -> None:
        self.answers: list[dict[str, Any] | None] = []
        self.calls: list[tuple[str, str]] = []
        self.providers = {"fake": object()}
        self._voters = [Voter("fake", f"m{i}") for i in range(3)]

    async def vote(self, system: str, user: str, schema: type[BaseModel]) -> list[Vote]:
        self.calls.append((system, user))
        votes = []
        for i, ans in enumerate(self.answers):
            voter = Voter("fake", f"m{i}")
            if ans is None:
                votes.append(Vote(voter, None, None, "timeout"))
                continue
            try:
                votes.append(Vote(voter, schema.model_validate(ans), json.dumps(ans), None, 5))
            except ValidationError as exc:
                votes.append(Vote(voter, None, json.dumps(ans), str(exc)))
        return votes

    async def refresh_models(self):
        return self._voters

    def status(self):
        return [{"voter": v.key} for v in self._voters]

    async def aclose(self):
        pass


def buy(conf: float = 0.8, product: str = "INTRADAY", **kw: Any) -> dict[str, Any]:
    return {
        "news_valid": True,
        "action": "BUY",
        "product": product,
        "confidence": conf,
        "entry_price": 1000,
        "stop_loss": 994,
        "target": 1015,
        "time_horizon_minutes": 60,
        "reasoning": "results beat",
        **kw,
    }


def no_trade() -> dict[str, Any]:
    return {"news_valid": True, "action": "NO_TRADE", "confidence": 0.6, "reasoning": "priced in"}


def alert(article_id: int = 1, tickers: list[str] | None = None, **kw: Any) -> dict[str, Any]:
    return {
        "type": "news_signal",
        "article_id": article_id,
        "cluster_id": kw.pop("cluster_id", f"c{article_id}"),
        "is_first_report": True,
        "is_breaking": True,
        "event_type": "earnings",
        "urgency_score": 0.8,
        "tickers": ["INFY"] if tickers is None else tickers,
        "topics": ["IT"],
        "sentiment_score": 0.8,
        "published_at": "2026-12-14T04:25:00+00:00",
        "ingested_at": "2026-12-14T04:26:00+00:00",
        "title": "Infosys beats estimates",
        "source_name": "moneycontrol",
        "url": f"https://x/{article_id}",
        **kw,
    }


@pytest.fixture
def settings(tmp_path: Path) -> Settings:
    return Settings(
        _env_file=None,
        database_url=f"sqlite+aiosqlite:///{(tmp_path / 'test.db').as_posix()}",
        dry_run=True,
        order_fill_wait_seconds=0,
        min_traded_value_crore=0,  # the fake candles trade next to nothing
        anthropic_api_key="",
        openrouter_api_key="",
        groq_api_key="",
        gemini_api_key="",
        holidays_file=tmp_path / "none.yaml",
    )


@pytest.fixture
def clock() -> MutableClock:
    return MutableClock(MON_10_00_IST)


@pytest.fixture
def broker() -> FakeBroker:
    return FakeBroker()


@pytest.fixture
def analysis() -> FakeAnalysis:
    return FakeAnalysis()


@pytest.fixture
def panel() -> FakePanel:
    return FakePanel()


@pytest_asyncio.fixture
async def container(settings, clock, broker, analysis, panel):
    engine = create_engine(settings)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    c = build_container(
        settings,
        clock=clock,
        broker=broker,
        analysis=analysis,
        panel=panel,
        engine=engine,
        redis=fakeredis.aioredis.FakeRedis(decode_responses=True),
        calendar=MarketCalendar(settings, holidays=set()),
    )
    yield c
    await c.redis.aclose()
    await engine.dispose()
