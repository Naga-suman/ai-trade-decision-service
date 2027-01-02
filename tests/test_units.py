"""Pure logic: JSON parsing, consensus, product choice, risk & sizing, market calendar, snapshot."""

from __future__ import annotations

import json
from datetime import UTC, date, datetime

import pytest

from app.ai.base import Vote, Voter, extract_json
from app.ai.consensus import ConsensusRules, MajorityEntryConsensus, MajorityExitConsensus, decide_product
from app.config import Settings
from app.gateways.analysis import StockAnalysis
from app.gateways.kite import spread_pct
from app.indicators.snapshot import build_snapshot
from app.market_calendar import MarketCalendar
from app.risk.rules import Budget, RiskInput, check_trade
from app.schemas import AIEntryVerdict, AIExitVerdict
from app.services.execution import on_tick
from tests.conftest import FRI_20_00_IST, MON_08_00_IST, MON_10_00_IST, MON_15_16_IST, buy, no_trade, scan, signals

# ------------------------------------------------------------------ JSON extraction


@pytest.mark.parametrize(
    "text",
    [
        '{"a": 1}',
        'Sure! ```json\n{"a": 1}\n``` hope that helps',
        'Thinking... the answer is {"a": 1} done',
        '{"note": "brace } inside", "a": 1}',
    ],
)
def test_extract_json_variants(text):
    assert extract_json(text)["a"] == 1


def test_extract_json_rejects_garbage():
    with pytest.raises(ValueError):
        extract_json("no json here")


# ------------------------------------------------------------------ consensus


def votes(*answers, schema=AIEntryVerdict):
    return [
        Vote(Voter("p", f"m{i}"), schema.model_validate(a) if a else None, None, None if a else "err")
        for i, a in enumerate(answers)
    ]


RULES = ConsensusRules()


def test_two_of_three_buy_wins_with_median_levels():
    c = MajorityEntryConsensus(RULES).decide(votes(buy(0.8), buy(0.7, stop_loss=990), no_trade()))
    assert c.action == "BUY" and c.reason == "MAJORITY"
    assert c.stop_loss == 992 and c.confidence == 0.75 and len(c.agreeing) == 2


def test_one_of_three_is_not_enough():
    c = MajorityEntryConsensus(RULES).decide(votes(buy(), no_trade(), no_trade()))
    assert c.action == "NO_TRADE" and c.reason == "NO_MAJORITY"


def test_abstentions_do_not_count_as_votes():
    c = MajorityEntryConsensus(RULES).decide(votes(buy(), None, None))
    assert c.action == "NO_TRADE" and c.reason == "INSUFFICIENT_VOTES"


def test_veto_when_news_called_invalid():
    fake = {**no_trade(), "news_valid": False, "confidence": 0.9}
    c = MajorityEntryConsensus(RULES).decide(votes(buy(), buy(), fake))
    assert c.reason == "NEWS_INVALID_VETO"


def test_low_mean_confidence_blocks():
    c = MajorityEntryConsensus(RULES).decide(votes(buy(0.6), buy(0.6), no_trade()))
    assert c.action == "NO_TRADE" and c.reason == "LOW_CONFIDENCE"


def test_many_voters_need_strict_majority():
    c = MajorityEntryConsensus(RULES).decide(votes(buy(), buy(), buy(), no_trade(), no_trade(), no_trade()))
    assert c.action == "NO_TRADE"
    c = MajorityEntryConsensus(RULES).decide(votes(buy(), buy(), buy(), buy(), no_trade(), no_trade()))
    assert c.action == "BUY"


def test_exit_consensus():
    ex = {"action": "EXIT", "confidence": 0.8}
    hold = {"action": "HOLD", "confidence": 0.6}
    tight = {"action": "TIGHTEN_SL", "new_stop_loss": 1003, "confidence": 0.7}
    s = MajorityExitConsensus(RULES)
    assert s.decide(votes(ex, ex, hold, schema=AIExitVerdict)).action == "EXIT"
    r = s.decide(votes(tight, ex, hold, schema=AIExitVerdict))
    assert r.action == "TIGHTEN_SL" and r.new_stop_loss == 1003
    assert s.decide(votes(ex, hold, hold, schema=AIExitVerdict)).action == "HOLD"


@pytest.mark.parametrize(
    ("action", "intraday", "delivery", "product_votes", "expected"),
    [
        ("BUY", True, False, {"DELIVERY": 3}, "INTRADAY"),
        ("BUY", False, True, {"INTRADAY": 3}, "DELIVERY"),
        ("BUY", True, True, {"DELIVERY": 2, "INTRADAY": 1}, "DELIVERY"),
        ("BUY", True, True, {"DELIVERY": 1, "INTRADAY": 1}, "INTRADAY"),
        ("SELL", True, True, {"DELIVERY": 3}, "INTRADAY"),
        ("SELL", False, True, {}, None),
        ("BUY", False, False, {}, None),
    ],
)
def test_decide_product(action, intraday, delivery, product_votes, expected):
    c = MajorityEntryConsensus(RULES).decide(votes(buy(), buy()))
    c.action, c.product_votes = action, product_votes
    assert decide_product(c, intraday, delivery)[0] == expected


# ------------------------------------------------------------------ risk & money


def risk_in(**kw):
    base = dict(
        side="BUY",
        ltp=1000,
        stop_loss=994,
        target=1015,
        atr=4,
        open_positions=0,
        max_open_positions=5,
        today_pnl=0,
        max_daily_loss=2000,
        min_reward_risk=1.5,
        min_sl_atr=0.5,
        max_sl_atr=3,
    )
    return RiskInput(**{**base, **kw})


def test_each_trade_uses_ten_percent_of_available_funds():
    b = Budget(available_funds=100_000, deployed=50_000, capital_usage_pct=10)
    assert b.per_trade == 10_000  # 10% of what is free now; open positions don't reduce it further
    r = check_trade(risk_in(), b)
    assert r.ok and r.quantity == 10


def test_money_out_when_funds_cannot_buy_one_share():
    r = check_trade(risk_in(), Budget(available_funds=900, deployed=0, capital_usage_pct=10))
    assert not r.ok and r.reason == "INSUFFICIENT_FUNDS" and r.money_out


def test_price_above_ten_percent_is_not_money_out():
    r = check_trade(risk_in(ltp=3000, stop_loss=2990, target=3020, atr=None), Budget(20_000, 0, 10))
    assert r.reason == "PRICE_ABOVE_TRADE_BUDGET" and not r.money_out


@pytest.mark.parametrize(
    ("kw", "reason"),
    [
        ({"stop_loss": 1001}, "STOP_LOSS_WRONG_SIDE"),
        ({"target": 999}, "TARGET_ALREADY_PASSED"),
        ({"target": 1005}, "REWARD_RISK_TOO_LOW"),
        ({"stop_loss": 999, "target": 1010}, "STOP_LOSS_TOO_TIGHT_FOR_ATR"),
        ({"stop_loss": 980, "target": 1040}, "STOP_LOSS_TOO_WIDE_FOR_ATR"),
        ({"open_positions": 5}, "MAX_OPEN_POSITIONS"),
        ({"today_pnl": -2500}, "DAILY_LOSS_LIMIT"),
        ({"side": "SELL", "stop_loss": 1006, "target": 985}, "OK"),
        ({"analysis_agreement": 0.49, "min_analysis_agreement": 0.5}, "ANALYSIS_DISAGREES"),
        ({"analysis_agreement": None, "min_analysis_agreement": 0.5}, "ANALYSIS_DISAGREES"),
        ({"analysis_agreement": 0.5, "min_analysis_agreement": 0.5}, "OK"),
    ],
)
def test_risk_rules(kw, reason):
    b = Budget(available_funds=100_000, deployed=0, capital_usage_pct=10)
    assert check_trade(risk_in(**kw), b).reason == reason


# ------------------------------------------------------------------ calendar


def cal(holidays=None):
    return MarketCalendar(Settings(_env_file=None), holidays=holidays or set())


def test_entry_window():
    c = cal()
    assert c.in_entry_window(MON_10_00_IST)
    assert not c.in_entry_window(MON_08_00_IST)
    assert not c.in_entry_window(datetime(2026, 12, 14, 9, 20, tzinfo=UTC))  # 14:50 IST
    assert c.is_market_open(datetime(2026, 12, 14, 9, 20, tzinfo=UTC))
    assert not c.is_market_open(datetime(2026, 12, 12, 5, 0, tzinfo=UTC))  # Saturday


def test_deferred_run_times():
    c = cal()
    ist = lambda d: c.local(d).strftime("%a %H:%M")  # noqa: E731
    assert ist(c.deferred_run_at(FRI_20_00_IST)) == "Mon 09:20"
    assert ist(c.deferred_run_at(MON_08_00_IST)) == "Mon 09:20"
    assert ist(c.deferred_run_at(MON_15_16_IST)) == "Tue 09:20"
    c2 = cal({date(2026, 12, 14)})  # Monday holiday
    assert ist(c2.deferred_run_at(FRI_20_00_IST)) == "Tue 09:20"


# ------------------------------------------------------------------ snapshot


def test_snapshot_derived_values():
    q = {"last_price": 1000.0, "volume": 50_000, "ohlc": {"open": 990, "high": 1010, "low": 985, "close": 980}}
    daily = scan(atr=20)
    daily["candles"] = [{"volume": 25_000}] * 21
    analysis = StockAnalysis({"scan_15m": scan(), "scan_day": daily, "signals_15m": signals(up=6, down=2)})
    s = build_snapshot("INFY", q, analysis)
    d = s.to_dict()["derived"]
    assert d["gap_pct"] == 1.02 and d["change_pct"] == 2.04 and d["relative_volume_vs_20d"] == 2.0
    assert s.atr_intraday == 4.0 and s.atr_daily == 20
    assert s.to_dict()["patterns_15m_recent"][0]["name"] == "Bullish Engulfing"
    view = s.to_dict()["analysis"]["intraday_15m"]
    assert len(view["signals_up"]) == 6 and "supertrend" in view["signals_up"] and view["up_share"] == 0.75
    assert view["support"] == [[990.12, 992.0]] and "resistance" not in view  # rounded, empty values dropped
    assert (s.agreement("BUY", "INTRADAY"), s.agreement("SELL", "INTRADAY")) == (0.75, 0.25)
    assert s.agreement("BUY", "DELIVERY") is None  # no daily signals were loaded
    _ = MON_10_00_IST


def test_no_trade_with_zero_horizon_is_a_valid_vote():
    verdict = AIEntryVerdict.model_validate(
        {"news_valid": True, "action": "NO_TRADE", "confidence": 0.65, "stop_loss": 0, "target": 0, "time_horizon_minutes": 0}
    )
    assert verdict.action == "NO_TRADE" and verdict.time_horizon_minutes is None


@pytest.mark.parametrize(
    ("kw", "reason"),
    [
        ({"side": "SELL", "index_change_pct": 0.3, "stop_loss": 1006, "target": 985}, "AGAINST_MARKET"),
        ({"side": "SELL", "index_change_pct": 0.1, "stop_loss": 1006, "target": 985}, "OK"),
        ({"index_change_pct": -0.3}, "AGAINST_MARKET"),
        ({"index_change_pct": 0.3}, "OK"),
        ({"index_change_pct": None}, "AGAINST_MARKET"),
        ({"index_change_pct": 0, "traded_value_crore": 4}, "TOO_FEW_SHARES_TRADED"),
        ({"index_change_pct": 0, "traded_value_crore": None}, "TOO_FEW_SHARES_TRADED"),
        ({"index_change_pct": 0, "spread_pct": 0.3}, "SPREAD_TOO_WIDE"),
        ({"index_change_pct": 0, "spread_pct": float("inf")}, "SPREAD_TOO_WIDE"),
    ],
)
def test_market_and_liquidity_rules(kw, reason):
    rules = {"market_direction_pct": 0.25, "min_traded_value_crore": 10, "max_spread_pct": 0.15, "traded_value_crore": 50}
    r = check_trade(risk_in(**(rules | kw)), Budget(100_000, 0, 10))
    assert r.reason == reason
    json.dumps(r.to_dict(), allow_nan=False)  # stored as JSON


def test_stop_price_is_on_the_price_step_and_never_tighter():
    assert on_tick(994.03, 0.05, "BUY") == 994.0
    assert on_tick(994.03, 0.05, "SELL") == 994.05
    assert on_tick(994.05, 0.05, "BUY") == on_tick(994.05, 0.05, "SELL") == 994.05
    assert on_tick(5003, 0.5, "BUY") == 5003


def test_spread_from_the_order_book():
    assert spread_pct({"last_price": 100}) is None
    assert spread_pct({"depth": {"buy": [{"price": 99.9}], "sell": [{"price": 100.1}]}}) == 0.2
    assert spread_pct({"depth": {"buy": [{"price": 100}], "sell": [{"price": 0}]}}) == float("inf")
