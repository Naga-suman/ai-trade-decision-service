"""Hard risk rules and position sizing. The AI cannot override anything here.

Money rule: each trade may use at most CAPITAL_USAGE_PCT (10%) of the funds
available at the moment it is placed. MAX_OPEN_POSITIONS separately caps how
many trades can be open at once.
"""

from __future__ import annotations

import math
from dataclasses import asdict, dataclass, field
from typing import Any


@dataclass
class Budget:
    available_funds: float  # cash the broker says is free right now
    deployed: float  # value currently held in this service's open positions (for the account value)
    capital_usage_pct: float

    @property
    def account_value(self) -> float:
        return self.available_funds + self.deployed

    @property
    def per_trade(self) -> float:
        return max(0.0, self.available_funds) * self.capital_usage_pct / 100

    def to_dict(self) -> dict[str, Any]:
        return {
            **asdict(self),
            "account_value": round(self.account_value, 2),
            "per_trade": round(self.per_trade, 2),
        }


@dataclass
class RiskInput:
    side: str  # BUY | SELL
    ltp: float
    stop_loss: float | None
    target: float | None
    atr: float | None
    open_positions: int
    max_open_positions: int
    today_pnl: float
    max_daily_loss: float  # positive rupee amount
    min_reward_risk: float
    min_sl_atr: float
    max_sl_atr: float
    analysis_agreement: float | None = None  # share of analysis signals pointing the trade's way
    min_analysis_agreement: float = 0.0  # 0 = rule off
    index_change_pct: float | None = None  # the market index against yesterday's close
    market_direction_pct: float = 0.0  # 0 = rule off
    traded_value_crore: float | None = None
    min_traded_value_crore: float = 0.0  # 0 = rule off
    spread_pct: float | None = None  # None = the quote had no order book
    max_spread_pct: float = 0.0  # 0 = rule off


@dataclass
class RiskResult:
    ok: bool
    reason: str  # "OK" or the first rule that failed
    quantity: int = 0
    reward_risk: float | None = None
    money_out: bool = False  # true when the rejection is because funds/budget ran out
    # every rule evaluated: {"rule", "passed", "value", "required"}; kept even after a failure for analysis
    checks: list[dict[str, Any]] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def check_trade(r: RiskInput, budget: Budget) -> RiskResult:
    """Evaluate every rule (so the journal shows all of them); the first failure is the reason."""
    checks: list[dict[str, Any]] = []

    def add(rule: str, passed: bool, value: Any, required: str) -> None:
        checks.append({"rule": rule, "passed": bool(passed), "value": value, "required": required})

    add("MAX_OPEN_POSITIONS", r.open_positions < r.max_open_positions, r.open_positions, f"< {r.max_open_positions}")
    add(
        "DAILY_LOSS_LIMIT",
        not (r.max_daily_loss > 0 and r.today_pnl <= -r.max_daily_loss),
        round(r.today_pnl, 2),
        f"> -{round(r.max_daily_loss, 2)}",
    )
    levels = bool(r.stop_loss and r.target)
    add("MISSING_PRICE_LEVELS", levels, {"stop_loss": r.stop_loss, "target": r.target}, "both set")
    rr: float | None = None
    if levels:
        buy = r.side == "BUY"
        risk = (r.ltp - r.stop_loss) if buy else (r.stop_loss - r.ltp)
        reward = (r.target - r.ltp) if buy else (r.ltp - r.target)
        add("STOP_LOSS_WRONG_SIDE", risk > 0, r.stop_loss, f"{'<' if buy else '>'} ltp {r.ltp}")
        add("TARGET_ALREADY_PASSED", reward > 0, r.target, f"{'>' if buy else '<'} ltp {r.ltp}")
        if risk > 0 and reward > 0:
            rr = round(reward / risk, 2)
            add("REWARD_RISK_TOO_LOW", rr >= r.min_reward_risk, rr, f">= {r.min_reward_risk}")
            if r.atr:
                multiple = round(risk / r.atr, 2)
                add("STOP_LOSS_TOO_TIGHT_FOR_ATR", risk >= r.min_sl_atr * r.atr, multiple, f">= {r.min_sl_atr} x ATR")
                add("STOP_LOSS_TOO_WIDE_FOR_ATR", risk <= r.max_sl_atr * r.atr, multiple, f"<= {r.max_sl_atr} x ATR")
    if r.min_analysis_agreement > 0:
        agree = r.analysis_agreement
        add(
            "ANALYSIS_DISAGREES", agree is not None and agree >= r.min_analysis_agreement, agree, f">= {r.min_analysis_agreement}"
        )
    if r.market_direction_pct > 0:
        move, limit = r.index_change_pct, r.market_direction_pct
        with_market = move is not None and (move > -limit if r.side == "BUY" else move < limit)
        add("AGAINST_MARKET", with_market, move, f"index {'> -' if r.side == 'BUY' else '< +'}{limit}%")
    if r.min_traded_value_crore > 0:
        value = r.traded_value_crore
        enough = value is not None and value >= r.min_traded_value_crore
        add("TOO_FEW_SHARES_TRADED", enough, value, f">= Rs {r.min_traded_value_crore} crore a day")
    if r.max_spread_pct > 0 and r.spread_pct is not None:
        two_sided = math.isfinite(r.spread_pct)
        add(
            "SPREAD_TOO_WIDE",
            r.spread_pct <= r.max_spread_pct,
            r.spread_pct if two_sided else "no buyers or no sellers",
            f"<= {r.max_spread_pct}%",
        )
    has_funds = budget.available_funds >= r.ltp
    add("INSUFFICIENT_FUNDS", has_funds, round(budget.available_funds, 2), f">= ltp {r.ltp}")
    qty = math.floor(budget.per_trade / r.ltp) if r.ltp > 0 else 0
    if has_funds:
        add("PRICE_ABOVE_TRADE_BUDGET", qty >= 1, round(budget.per_trade, 2), f">= ltp {r.ltp}")

    failed = next((c for c in checks if not c["passed"]), None)
    if failed:
        return RiskResult(False, failed["rule"], reward_risk=rr, money_out=failed["rule"] == "INSUFFICIENT_FUNDS", checks=checks)
    return RiskResult(True, "OK", quantity=qty, reward_risk=rr, checks=checks)
