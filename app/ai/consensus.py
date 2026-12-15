"""Turn many votes into one decision. Strategies are pluggable via the protocols below."""

from __future__ import annotations

from collections import Counter
from dataclasses import asdict, dataclass, field
from statistics import mean, median
from typing import Any, Protocol

from app.ai.base import Vote
from app.schemas import AIEntryVerdict, AIExitVerdict


@dataclass
class ConsensusRules:
    min_valid_votes: int = 2
    min_agree_votes: int = 2
    min_agree_ratio: float = 0.5  # agreeing / valid must be strictly greater than this
    min_confidence: float = 0.65
    veto_ratio: float = 0.33
    veto_confidence: float = 0.7


@dataclass
class EntryConsensus:
    action: str  # BUY | SELL | NO_TRADE
    reason: str
    valid_votes: int
    total_votes: int
    tally: dict[str, int] = field(default_factory=dict)
    agreeing: list[str] = field(default_factory=list)
    confidence: float | None = None
    entry_price: float | None = None
    stop_loss: float | None = None
    target: float | None = None
    time_horizon_minutes: int | None = None
    product_votes: dict[str, int] = field(default_factory=dict)
    reasoning: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class ExitConsensus:
    action: str  # HOLD | EXIT | TIGHTEN_SL
    reason: str
    valid_votes: int
    total_votes: int
    tally: dict[str, int] = field(default_factory=dict)
    new_stop_loss: float | None = None
    confidence: float | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


class EntryStrategy(Protocol):
    def decide(self, votes: list[Vote]) -> EntryConsensus: ...


class ExitStrategy(Protocol):
    def decide(self, votes: list[Vote]) -> ExitConsensus: ...


def _median(values: list[float | int | None]) -> float | None:
    vals = [float(v) for v in values if v is not None and v > 0]
    return round(median(vals), 2) if vals else None


def _is_majority(count: int, valid: int, rules: ConsensusRules) -> bool:
    return count >= rules.min_agree_votes and valid > 0 and count / valid > rules.min_agree_ratio


class MajorityEntryConsensus:
    def __init__(self, rules: ConsensusRules) -> None:
        self.rules = rules

    def decide(self, votes: list[Vote]) -> EntryConsensus:
        r = self.rules
        valid: list[AIEntryVerdict] = [v.verdict for v in votes if v.valid]
        tally = dict(Counter(v.action for v in valid))
        base = {"valid_votes": len(valid), "total_votes": len(votes), "tally": tally}
        if len(valid) < r.min_valid_votes:
            return EntryConsensus("NO_TRADE", "INSUFFICIENT_VOTES", **base)

        vetoes = [v for v in valid if not v.news_valid and v.confidence >= r.veto_confidence]
        if vetoes and len(vetoes) / len(valid) >= r.veto_ratio:
            return EntryConsensus("NO_TRADE", "NEWS_INVALID_VETO", **base)

        for action in ("BUY", "SELL"):
            count = tally.get(action, 0)
            if not _is_majority(count, len(valid), r):
                continue
            agreeing_votes = [v for v in votes if v.valid and v.verdict.action == action]
            agreeing = [v.verdict for v in agreeing_votes]
            conf = round(mean(v.confidence for v in agreeing), 3)
            result = EntryConsensus(
                action,
                "MAJORITY",
                **base,
                agreeing=[v.voter.key for v in agreeing_votes],
                confidence=conf,
                entry_price=_median([v.entry_price for v in agreeing]),
                stop_loss=_median([v.stop_loss for v in agreeing]),
                target=_median([v.target for v in agreeing]),
                time_horizon_minutes=int(_median([v.time_horizon_minutes for v in agreeing]) or 0) or None,
                product_votes=dict(Counter(v.product for v in agreeing if v.product)),
                reasoning=[f"{vv.voter.key}: {vv.verdict.reasoning[:200]}" for vv in agreeing_votes],
            )
            if conf < r.min_confidence:
                result.action, result.reason = "NO_TRADE", "LOW_CONFIDENCE"
            return result
        return EntryConsensus("NO_TRADE", "NO_MAJORITY", **base)


class MajorityExitConsensus:
    def __init__(self, rules: ConsensusRules) -> None:
        self.rules = rules

    def decide(self, votes: list[Vote]) -> ExitConsensus:
        r = self.rules
        valid: list[AIExitVerdict] = [v.verdict for v in votes if v.valid]
        tally = dict(Counter(v.action for v in valid))
        base = {"valid_votes": len(valid), "total_votes": len(votes), "tally": tally}
        if len(valid) < r.min_valid_votes:
            return ExitConsensus("HOLD", "INSUFFICIENT_VOTES", **base)
        if _is_majority(tally.get("EXIT", 0), len(valid), r):
            conf = round(mean(v.confidence for v in valid if v.action == "EXIT"), 3)
            return ExitConsensus("EXIT", "MAJORITY", **base, confidence=conf)
        # Tightening is low-risk, so EXIT votes count towards it too (both want less exposure).
        tighten = [v for v in valid if v.action == "TIGHTEN_SL" and v.new_stop_loss]
        if tighten and _is_majority(len(tighten) + tally.get("EXIT", 0), len(valid), r):
            return ExitConsensus(
                "TIGHTEN_SL",
                "MAJORITY",
                **base,
                new_stop_loss=_median([v.new_stop_loss for v in tighten]),
                confidence=round(mean(v.confidence for v in tighten), 3),
            )
        return ExitConsensus("HOLD", "NO_MAJORITY_FOR_CHANGE", **base)


def decide_product(consensus: EntryConsensus, intraday_enabled: bool, delivery_enabled: bool) -> tuple[str | None, str]:
    """Pick INTRADAY or DELIVERY. Returns (product or None, reason)."""
    if not intraday_enabled and not delivery_enabled:
        return None, "NO_PRODUCT_ENABLED"
    if consensus.action == "SELL":  # delivery cannot be shorted
        return ("INTRADAY", "SELL_IS_INTRADAY_ONLY") if intraday_enabled else (None, "SHORT_NEEDS_INTRADAY")
    if intraday_enabled and not delivery_enabled:
        return "INTRADAY", "ONLY_INTRADAY_ENABLED"
    if delivery_enabled and not intraday_enabled:
        return "DELIVERY", "ONLY_DELIVERY_ENABLED"
    votes = consensus.product_votes
    if votes.get("DELIVERY", 0) > votes.get("INTRADAY", 0):
        return "DELIVERY", "AI_MAJORITY"
    return "INTRADAY", "AI_MAJORITY" if votes else "DEFAULT_INTRADAY"
