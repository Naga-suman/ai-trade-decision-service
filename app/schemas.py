"""Domain schemas: what the AI must return, and the alert payload we accept."""

from __future__ import annotations

from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator


def _upper(v: Any) -> Any:
    return v.strip().upper().replace(" ", "_") if isinstance(v, str) else v


def _pct(v: Any) -> Any:
    """Some models answer 75 instead of 0.75."""
    if isinstance(v, int | float) and not isinstance(v, bool) and 1 < v <= 100:
        return v / 100
    return v


def _no_horizon(v: Any) -> Any:
    """Models answer 0 with NO_TRADE. That means "none"; it must not throw the vote away."""
    return None if isinstance(v, int | float) and v <= 0 else v


class AlertPayload(BaseModel):
    """news-signals `build_alert_payload` output. Unknown keys are kept in the stored raw payload."""

    model_config = ConfigDict(extra="allow")

    type: str = "news_signal"
    article_id: int | None = None
    cluster_id: str | None = None
    is_first_report: bool = False
    is_breaking: bool = False
    event_type: str | None = None
    urgency_score: float | None = None
    impact_horizon: str | None = None
    tickers: list[str] = Field(default_factory=list)
    topics: list[str] = Field(default_factory=list)
    sentiment_score: float | None = None
    published_at: datetime | None = None
    ingested_at: datetime | None = None
    title: str | None = None
    source_name: str | None = None
    url: str | None = None

    @field_validator("tickers", mode="before")
    @classmethod
    def _norm_tickers(cls, v: Any) -> Any:
        if isinstance(v, list):
            seen: list[str] = []
            for t in v:
                s = str(t).strip().upper()
                if ":" in s:
                    s = s.split(":", 1)[1]
                if s and s not in seen:
                    seen.append(s)
            return seen
        return v


class AIEntryVerdict(BaseModel):
    news_valid: bool
    news_relevant_to_symbol: bool = True
    already_priced_in: bool = False
    action: Literal["BUY", "SELL", "NO_TRADE"]
    product: Literal["INTRADAY", "DELIVERY"] | None = None
    confidence: float = Field(ge=0.0, le=1.0)
    entry_price: float | None = None
    stop_loss: float | None = None
    target: float | None = None
    time_horizon_minutes: int | None = Field(default=None, ge=1)
    reasoning: str = ""

    _norm = field_validator("action", "product", mode="before")(_upper)
    _conf = field_validator("confidence", mode="before")(_pct)
    _horizon = field_validator("time_horizon_minutes", mode="before")(_no_horizon)


class AIExitVerdict(BaseModel):
    action: Literal["HOLD", "EXIT", "TIGHTEN_SL"]
    new_stop_loss: float | None = None
    confidence: float = Field(ge=0.0, le=1.0)
    reasoning: str = ""

    _norm = field_validator("action", mode="before")(_upper)
    _conf = field_validator("confidence", mode="before")(_pct)


class AIPreOpenVerdict(BaseModel):
    still_relevant: bool
    expected_direction: Literal["BUY", "SELL", "NEUTRAL"]
    expected_gap: Literal["UP", "DOWN", "FLAT", "UNKNOWN"] = "UNKNOWN"
    confidence: float = Field(ge=0.0, le=1.0)
    reasoning: str = ""

    _norm = field_validator("expected_direction", "expected_gap", mode="before")(_upper)
    _conf = field_validator("confidence", mode="before")(_pct)
