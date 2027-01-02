"""Compact, prompt-friendly market snapshot built from analysis-service's answers + the quote.

analysis-service computes the indicators (SMA/EMA, RSI, MACD, Stochastic,
ATR, Bollinger, VWAP, OBV) and patterns; this module adds derived values that
need the quote (gap, change, distances, relative volume).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from app.gateways.analysis import StockAnalysis
from app.indicators.digest import agreement, digest, direction_signals


def _r(v: Any, nd: int = 2) -> Any:
    if isinstance(v, float):
        return round(v, nd)
    if isinstance(v, dict):
        return {k: _r(x, nd) for k, x in v.items()}
    return v


def _pct(a: float | None, b: float | None) -> float | None:
    if a is None or not b:
        return None
    return round((a - b) / b * 100, 2)


def _recent_patterns(scan: dict[str, Any] | None, last_n_candles: int) -> list[dict[str, Any]]:
    if not scan:
        return []
    count = int(scan.get("candle_count") or 0)
    out = []
    for group in ("candlestick_patterns", "chart_patterns", "harmonic_patterns"):
        for p in scan.get(group) or []:
            idx = p.get("index")
            if idx is not None and count and idx < count - last_n_candles:
                continue
            out.append({"name": p.get("name"), "direction": p.get("direction"), "confidence": _r(p.get("confidence"))})
    return out[-8:]


def _candles(scan: dict[str, Any] | None) -> list[dict[str, Any]]:
    return list((scan or {}).get("candles") or [])


@dataclass
class MarketSnapshot:
    symbol: str
    ltp: float
    data: dict[str, Any] = field(default_factory=dict)
    atr_intraday: float | None = None
    atr_daily: float | None = None
    traded_value_crore: float | None = None  # average of the last 20 days
    signals: dict[str, dict[str, list[str]]] = field(default_factory=dict)  # product -> {"up": [...], "down": [...]}

    def agreement(self, side: str, product: str) -> float | None:
        """Share of the analysis signals on the product's timeframe that point the trade's way."""
        return agreement(self.signals.get(product), side)

    def to_dict(self) -> dict[str, Any]:
        return {"symbol": self.symbol, "ltp": self.ltp, **self.data}


def build_snapshot(
    symbol: str,
    quote: dict[str, Any],
    analysis: StockAnalysis,
) -> MarketSnapshot:
    intraday_scan, daily_scan = analysis.get("scan_15m"), analysis.get("scan_day")
    ltp = float(quote["last_price"])
    ohlc = quote.get("ohlc") or {}
    prev_close = ohlc.get("close")
    day_open = ohlc.get("open")
    intra = (intraday_scan or {}).get("indicators") or {}
    daily = (daily_scan or {}).get("indicators") or {}

    daily_candles = _candles(daily_scan)
    past_volumes = [c.get("volume") or 0 for c in daily_candles[-21:-1]]
    avg_vol = sum(past_volumes) / len(past_volumes) if past_volumes else None
    today_volume = quote.get("volume") or quote.get("volume_traded")

    last_intra = [
        {k: _r(c.get(k)) for k in ("timestamp", "open", "high", "low", "close", "volume")} for c in _candles(intraday_scan)[-6:]
    ]

    atr_i = intra.get("atr")
    atr_d = daily.get("atr")
    derived = {
        "prev_close": prev_close,
        "day_open": day_open,
        "day_high": ohlc.get("high"),
        "day_low": ohlc.get("low"),
        "change_pct": _pct(ltp, prev_close),
        "gap_pct": _pct(day_open, prev_close),
        "dist_from_intraday_vwap_pct": _pct(ltp, intra.get("vwap")),
        "dist_from_ema21_15m_pct": _pct(ltp, intra.get("ema_21")),
        "dist_from_sma50_daily_pct": _pct(ltp, daily.get("sma_50")),
        "dist_from_sma200_daily_pct": _pct(ltp, daily.get("sma_200")),
        "relative_volume_vs_20d": round(today_volume / avg_vol, 2) if today_volume and avg_vol else None,
        "atr_15m_pct": _pct((ltp + atr_i) if atr_i else None, ltp),
        "atr_daily_pct": _pct((ltp + atr_d) if atr_d else None, ltp),
        "upper_circuit": quote.get("upper_circuit_limit"),
        "lower_circuit": quote.get("lower_circuit_limit"),
    }
    data = {
        "derived": {k: v for k, v in derived.items() if v is not None},
        "indicators_15m": _r(intra),
        "patterns_15m_recent": _recent_patterns(intraday_scan, 5),
        "last_15m_candles": last_intra,
        "indicators_daily": _r(daily),
        "patterns_daily_recent": _recent_patterns(daily_scan, 3),
        "analysis": digest(analysis),
    }
    signals = {
        "INTRADAY": direction_signals(analysis.get("signals_15m")),
        "DELIVERY": direction_signals(analysis.get("signals_day")),
    }
    return MarketSnapshot(
        symbol=symbol,
        ltp=ltp,
        data=data,
        atr_intraday=atr_i,
        atr_daily=atr_d,
        traded_value_crore=round(avg_vol * ltp / 1e7, 2) if avg_vol else None,
        signals=signals,
    )
