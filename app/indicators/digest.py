"""Shrinks analysis-service's answers (about 100 KB per stock) to what a decision needs.

``direction_signals`` collects which way each directional signal points; the risk rule
ANALYSIS_DISAGREES and the AI prompt both use it. The signals overlap (several follow the
same trend), so the share is a tally, not a probability.
"""

from __future__ import annotations

from typing import Any

from app.gateways.analysis import StockAnalysis


def clean(v: Any) -> Any:
    """Round numbers and drop empty values, to keep the prompt small."""
    if isinstance(v, float):
        return round(v, 2)
    if isinstance(v, dict):
        out = {k: clean(x) for k, x in v.items()}
        return {k: x for k, x in out.items() if x is not None and x != [] and x != {}}
    if isinstance(v, list):
        return [clean(x) for x in v]
    return v


def outputs(response: dict[str, Any] | None) -> dict[str, dict[str, Any]]:
    """Calculator id -> output, without the calculators that failed."""
    results = (response or {}).get("results") or {}
    return {k: r["output"] for k, r in results.items() if not r.get("error") and isinstance(r.get("output"), dict)}


def _sign(x: Any) -> int:
    return (x > 0) - (x < 0) if isinstance(x, int | float) else 0


def direction_signals(response: dict[str, Any] | None) -> dict[str, list[str]]:
    """{"up": [...], "down": [...]}: the signals of one timeframe that take a side."""
    o = outputs(response)
    get = lambda calc, key: (o.get(calc) or {}).get(key)  # noqa: E731
    regime = o.get("trend_regime") or {}
    sides = {
        "supertrend": _sign(get("supertrend", "direction")),
        "keltner": _sign(get("keltner_channels", "state")),
        "adaptive_average": _sign(get("adaptive_ma", "slope")),
        "demand_index": _sign(get("demand_index", "value")),
        "trend_regime": _sign(regime.get("direction")) if regime.get("trending") else 0,
        "dow_theory": _sign((get("dow_theory", "primary") or {}).get("trend")),
        "weekly_rule": _sign(get("weekly_rule", "position")),
    }
    votes = (o.get("technical_checklist") or {}).get("votes") or {}
    return {
        "up": [*(votes.get("up") or []), *(k for k, v in sides.items() if v > 0)],
        "down": [*(votes.get("down") or []), *(k for k, v in sides.items() if v < 0)],
    }


def agreement(signals: dict[str, list[str]] | None, side: str) -> float | None:
    """Share (0..1) of the directional signals that point the way of a BUY or SELL; None without signals."""
    if not signals:
        return None
    up, down = len(signals["up"]), len(signals["down"])
    if not up + down:
        return None
    return round((up if side == "BUY" else down) / (up + down), 2)


def _timeframe(response: dict[str, Any] | None) -> dict[str, Any]:
    o = outputs(response)
    if not o:
        return {}
    a = o.get("technical_checklist") or {}
    signals = direction_signals(response)
    zones = a.get("5_support_resistance") or {}
    volume = a.get("7_volume_open_interest") or {}
    computer = a.get("22_computer_trend") or {}
    averages = a.get("13_moving_averages") or {}
    plan = o.get("trade_plan") or {}
    bands = o.get("bollinger_signals") or {}
    quality = o.get("data_quality") or {}
    return {
        "signals_up": signals["up"],
        "signals_down": signals["down"],
        "up_share": agreement(signals, "BUY"),
        "weekly_monthly": a.get("3_weekly_monthly"),
        "trends": {k: v.get("direction") for k, v in (a.get("4_trends") or {}).items() if isinstance(v, dict)},
        "support": [[z.get("low"), z.get("high")] for z in zones.get("support") or []],
        "resistance": [[z.get("low"), z.get("high")] for z in zones.get("resistance") or []],
        "retracement_zone": (a.get("8_retracements") or {}).get("zone"),
        "reversal_patterns": a.get("10_reversal_patterns"),
        "continuation_patterns": a.get("11_continuation_patterns"),
        "price_objectives": a.get("12_price_objectives"),
        "averages_aligned": averages.get("alignment"),
        "oscillator": a.get("14_overbought_oversold"),
        "divergences": [{k: d.get(k) for k in ("type", "direction", "bars_ago")} for d in a.get("15_divergences") or []],
        "volume_confirms_trend": volume.get("volume_confirms_trend"),
        "adx": computer.get("adx"),
        "regime": computer.get("regime"),
        "supertrend_line": (o.get("supertrend") or {}).get("value"),
        "bollinger": {k: bands.get(k) for k in ("percent_b", "squeeze")},
        "suggested_plan": {k: plan.get(k) for k in ("side", "stop", "target", "reward_risk", "with_trend")},
        "data_problems": None if quality.get("ok", True) else quality.get("counts"),
    }


def _levels(response: dict[str, Any] | None) -> dict[str, Any]:
    o = outputs(response)
    profile = o.get("market_profile") or {}
    latest = profile.get("latest") or {}
    return {
        "pivots": (o.get("intraday_pivots") or {}).get("floor"),
        "point_of_control": latest.get("poc"),
        "value_area": [latest[k] for k in ("value_area_low", "value_area_high") if latest.get(k) is not None],
        "price_vs_value_area": profile.get("close_vs_value"),
    }


def _relative_strength(response: dict[str, Any] | None) -> dict[str, Any]:
    strength = ((response or {}).get("output") or {}).get("relative_strength") or {}
    stock = next(iter((strength.get("symbols") or {}).values()), {})
    return {
        "against": strength.get("benchmark"),
        "change_pct_by_days": stock.get("change_pct"),
        "above_average": stock.get("above_ma"),
        "turning": stock.get("turning"),
    }


def _market(response: dict[str, Any] | None) -> dict[str, Any]:
    r = response or {}
    dow, out = r.get("dow") or {}, (r.get("breadth") or {}).get("output") or {}
    latest, mcclellan = out.get("latest") or {}, out.get("mcclellan") or {}
    return {
        "dow_theory_trend": dow.get("trend"),
        "dow_theory_status": dow.get("status"),
        "breadth_as_of": (latest.get("ts") or "")[:10] or None,
        "advances": latest.get("advances"),
        "declines": latest.get("declines"),
        "mcclellan": mcclellan.get("oscillator"),
        "mcclellan_zone": mcclellan.get("zone"),
        "breadth_rising": mcclellan.get("summation_rising"),
    }


def digest(analysis: StockAnalysis) -> dict[str, Any]:
    interest = outputs(analysis.get("futures")).get("open_interest") or {}
    reading = interest.get("reading") or {}
    relative = _relative_strength(analysis.get("relative_strength"))
    return clean(
        {
            "intraday_15m": _timeframe(analysis.get("signals_15m")),
            "daily": _timeframe(analysis.get("signals_day")),
            "levels_today": _levels(analysis.get("levels_5m")),
            "relative_strength": relative if relative["against"] else None,
            "futures_open_interest": {k: reading.get(k) for k in ("reading", "bias", "price_change_pct", "oi_change_pct")},
            "market": _market(analysis.get("market")),
            "unavailable": sorted(analysis.unavailable),
        }
    )
