"""ORM models.

Every working table has an ``*_archive`` twin with the same columns (plus
``archived_at``). The daily archive job moves rows older than RETENTION_DAYS
into the twin so the working tables stay small; nothing is ever thrown away.

Cross-table references (decision_id, position_id) are plain indexed integers
rather than foreign keys, because related rows are archived at different times.
Only parent/child pairs that always move together use real foreign keys.
"""

from __future__ import annotations

from datetime import date, datetime
from typing import Any

from sqlalchemy import JSON, BigInteger, Boolean, Date, DateTime, Float, ForeignKey, Integer, String, Text, UniqueConstraint, func
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

JSONType = JSON().with_variant(JSONB(), "postgresql")
# SQLite only auto-increments INTEGER PRIMARY KEY, so BigInteger ids fall back to Integer there.
BigId = BigInteger().with_variant(Integer(), "sqlite")


class Base(DeclarativeBase):
    pass


def _now_col() -> Mapped[datetime]:
    return mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


# --------------------------------------------------------------------------- #
# Status vocabularies (stored as strings so new values need no migration)
# --------------------------------------------------------------------------- #


class AlertStatus:
    RECEIVED = "RECEIVED"
    DEFERRED = "DEFERRED"
    PROCESSING = "PROCESSING"
    COMPLETED = "COMPLETED"


class TickerStatus:
    PENDING = "PENDING"
    DEFERRED = "DEFERRED"
    EVALUATING = "EVALUATING"
    IGNORED = "IGNORED"
    NO_TRADE = "NO_TRADE"
    REJECTED_RISK = "REJECTED_RISK"
    DATA_UNAVAILABLE = "DATA_UNAVAILABLE"
    DRY_RUN = "DRY_RUN"
    ORDER_PLACED = "ORDER_PLACED"
    ORDER_FAILED = "ORDER_FAILED"

    # Statuses the dispatcher still has to work on (DATA_UNAVAILABLE only while retries remain).
    WAITING = (PENDING, DEFERRED, DATA_UNAVAILABLE)
    FINAL = (IGNORED, NO_TRADE, REJECTED_RISK, DRY_RUN, ORDER_PLACED, ORDER_FAILED)


class PositionStatus:
    SUBMITTING = "SUBMITTING"  # row written, order being sent
    SUBMIT_UNKNOWN = "SUBMIT_UNKNOWN"  # send timed out: the broker may or may not have it
    PENDING_FILL = "PENDING_FILL"
    OPEN = "OPEN"
    EXIT_PENDING = "EXIT_PENDING"
    CLOSED = "CLOSED"
    CLOSED_EXTERNAL = "CLOSED_EXTERNAL"  # flattened outside this service
    FAILED = "FAILED"

    ACTIVE = (SUBMITTING, SUBMIT_UNKNOWN, PENDING_FILL, OPEN, EXIT_PENDING)
    DONE = (CLOSED, CLOSED_EXTERNAL, FAILED)


class ChargeStatus:
    PENDING = "PENDING"  # leg filled, charges not fetched yet (retried by the charges job)
    CALCULATED = "CALCULATED"  # exact figures from Kite's contract-note calculator
    ESTIMATED = "ESTIMATED"  # Kite unavailable: computed locally from the configured rate card


class ChargeLeg:
    ENTRY = "ENTRY"
    EXIT = "EXIT"


# --------------------------------------------------------------------------- #
# Column mixins: shared by each table and its archive twin
# --------------------------------------------------------------------------- #


class AlertCols:
    id: Mapped[int] = mapped_column(BigId, primary_key=True)
    article_id: Mapped[int | None] = mapped_column(BigInteger)
    cluster_id: Mapped[str | None] = mapped_column(String(64))
    source: Mapped[str] = mapped_column(String(16))  # STREAM | BACKFILL | MANUAL
    stream_id: Mapped[str | None] = mapped_column(String(40))
    payload: Mapped[dict[str, Any]] = mapped_column(JSONType)
    title: Mapped[str | None] = mapped_column(Text)
    tickers: Mapped[list[str]] = mapped_column(JSONType, default=list)
    urgency_score: Mapped[float | None] = mapped_column(Float)
    published_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    ingested_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    received_at: Mapped[datetime] = _now_col()
    received_in_market_hours: Mapped[bool] = mapped_column(Boolean, default=False)
    status: Mapped[str] = mapped_column(String(16))
    order_placed: Mapped[bool] = mapped_column(Boolean, default=False)
    outcome_summary: Mapped[str | None] = mapped_column(Text)
    updated_at: Mapped[datetime] = _now_col()


class AlertTickerCols:
    id: Mapped[int] = mapped_column(BigId, primary_key=True)
    symbol: Mapped[str] = mapped_column(String(32))
    status: Mapped[str] = mapped_column(String(20))
    status_reason: Mapped[str | None] = mapped_column(Text)
    eligible_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    deferred: Mapped[bool] = mapped_column(Boolean, default=False)  # arrived while entries were closed
    retry_count: Mapped[int] = mapped_column(Integer, default=0)
    decision_id: Mapped[int | None] = mapped_column(BigInteger)
    position_id: Mapped[int | None] = mapped_column(BigInteger)
    created_at: Mapped[datetime] = _now_col()
    updated_at: Mapped[datetime] = _now_col()


class DecisionCols:
    id: Mapped[int] = mapped_column(BigId, primary_key=True)
    symbol: Mapped[str] = mapped_column(String(32))
    kind: Mapped[str] = mapped_column(String(16))  # ENTRY | PRE_OPEN | EXIT
    deferred: Mapped[bool] = mapped_column(Boolean, default=False)
    position_id: Mapped[int | None] = mapped_column(BigInteger)
    alert_ids: Mapped[list[int]] = mapped_column(JSONType, default=list)
    prompt_version: Mapped[str] = mapped_column(String(16))
    market_context: Mapped[dict[str, Any] | None] = mapped_column(JSONType)  # indicators + quote + derived
    consensus: Mapped[dict[str, Any] | None] = mapped_column(JSONType)
    risk_result: Mapped[dict[str, Any] | None] = mapped_column(JSONType)
    final_action: Mapped[str | None] = mapped_column(String(24))
    created_at: Mapped[datetime] = _now_col()


class ProviderResponseCols:
    id: Mapped[int] = mapped_column(BigId, primary_key=True)
    provider: Mapped[str] = mapped_column(String(32))
    model: Mapped[str] = mapped_column(String(160))
    latency_ms: Mapped[int | None] = mapped_column(Integer)
    raw_text: Mapped[str | None] = mapped_column(Text)
    parsed: Mapped[dict[str, Any] | None] = mapped_column(JSONType)
    error: Mapped[str | None] = mapped_column(Text)
    created_at: Mapped[datetime] = _now_col()


class PositionCols:
    id: Mapped[int] = mapped_column(BigId, primary_key=True)
    symbol: Mapped[str] = mapped_column(String(32))
    exchange: Mapped[str] = mapped_column(String(8))
    side: Mapped[str] = mapped_column(String(4))  # BUY | SELL
    product: Mapped[str] = mapped_column(String(8))  # MIS | CNC
    quantity: Mapped[int] = mapped_column(Integer)
    is_paper: Mapped[bool] = mapped_column(Boolean, default=False)
    status: Mapped[str] = mapped_column(String(20))
    entry_decision_id: Mapped[int | None] = mapped_column(BigInteger)
    entry_tag: Mapped[str] = mapped_column(String(20))
    entry_order_id: Mapped[str | None] = mapped_column(String(40))
    entry_price: Mapped[float | None] = mapped_column(Float)
    stop_loss: Mapped[float] = mapped_column(Float)
    target: Mapped[float] = mapped_column(Float)
    time_horizon_minutes: Mapped[int | None] = mapped_column(Integer)
    thesis: Mapped[str | None] = mapped_column(Text)
    opened_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_price: Mapped[float | None] = mapped_column(Float)
    unrealized_pnl: Mapped[float | None] = mapped_column(Float)
    last_checked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    stop_order_id: Mapped[str | None] = mapped_column(String(40))  # live stop-loss order waiting at the broker
    exit_tag: Mapped[str | None] = mapped_column(String(20))
    exit_order_id: Mapped[str | None] = mapped_column(String(40))
    exit_price: Mapped[float | None] = mapped_column(Float)
    exit_reason: Mapped[str | None] = mapped_column(String(24))
    exit_decision_id: Mapped[int | None] = mapped_column(BigInteger)
    realized_pnl: Mapped[float | None] = mapped_column(Float)  # gross: price move x quantity
    charges_total: Mapped[float | None] = mapped_column(Float)  # entry + exit charges recorded so far
    net_pnl: Mapped[float | None] = mapped_column(Float)  # realized_pnl - charges, once every leg has charges
    closed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    note: Mapped[str | None] = mapped_column(Text)
    created_at: Mapped[datetime] = _now_col()
    updated_at: Mapped[datetime] = _now_col()


class OrderChargeCols:
    """Charges for one filled order (a position's entry or exit leg)."""

    id: Mapped[int] = mapped_column(BigId, primary_key=True)
    position_id: Mapped[int] = mapped_column(BigInteger)
    leg: Mapped[str] = mapped_column(String(8))  # ENTRY | EXIT
    trade_date: Mapped[date] = mapped_column(Date)  # IST day the order filled
    is_paper: Mapped[bool] = mapped_column(Boolean, default=False)
    order_id: Mapped[str | None] = mapped_column(String(40))
    tag: Mapped[str | None] = mapped_column(String(20))
    symbol: Mapped[str] = mapped_column(String(32))
    exchange: Mapped[str] = mapped_column(String(8))
    product: Mapped[str] = mapped_column(String(8))  # MIS | CNC
    transaction_type: Mapped[str] = mapped_column(String(4))  # BUY | SELL (this order's side)
    quantity: Mapped[int] = mapped_column(Integer)
    price: Mapped[float] = mapped_column(Float)  # average fill price
    turnover: Mapped[float] = mapped_column(Float)  # quantity x price
    status: Mapped[str] = mapped_column(String(12))  # PENDING | CALCULATED | ESTIMATED
    brokerage: Mapped[float] = mapped_column(Float, default=0.0)
    stt: Mapped[float] = mapped_column(Float, default=0.0)  # securities transaction tax
    exchange_txn_charge: Mapped[float] = mapped_column(Float, default=0.0)
    sebi_charge: Mapped[float] = mapped_column(Float, default=0.0)
    stamp_duty: Mapped[float] = mapped_column(Float, default=0.0)
    gst: Mapped[float] = mapped_column(Float, default=0.0)
    dp_charge: Mapped[float] = mapped_column(Float, default=0.0)  # depository fee on delivery sells (not in Kite's note)
    total: Mapped[float] = mapped_column(Float, default=0.0)
    raw: Mapped[dict[str, Any] | None] = mapped_column(JSONType)  # Kite's response, for audit
    attempts: Mapped[int] = mapped_column(Integer, default=0)
    last_error: Mapped[str | None] = mapped_column(Text)
    calculated_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = _now_col()
    updated_at: Mapped[datetime] = _now_col()


class NotificationCols:
    id: Mapped[int] = mapped_column(BigId, primary_key=True)
    kind: Mapped[str] = mapped_column(String(40))
    severity: Mapped[str] = mapped_column(String(10))  # INFO | WARNING | CRITICAL
    title: Mapped[str] = mapped_column(Text)
    message: Mapped[str] = mapped_column(Text)
    payload: Mapped[dict[str, Any] | None] = mapped_column(JSONType)
    dedupe_key: Mapped[str | None] = mapped_column(String(160))
    channels_sent: Mapped[list[str]] = mapped_column(JSONType, default=list)
    read: Mapped[bool] = mapped_column(Boolean, default=False)
    created_at: Mapped[datetime] = _now_col()


# --------------------------------------------------------------------------- #
# Working tables
# --------------------------------------------------------------------------- #


class Alert(AlertCols, Base):
    __tablename__ = "alerts"
    article_id: Mapped[int | None] = mapped_column(BigInteger, unique=True)
    status: Mapped[str] = mapped_column(String(16), index=True)
    received_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False, index=True)


class AlertTicker(AlertTickerCols, Base):
    __tablename__ = "alert_tickers"
    alert_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("alerts.id", ondelete="CASCADE"), index=True)
    symbol: Mapped[str] = mapped_column(String(32), index=True)
    status: Mapped[str] = mapped_column(String(20), index=True)


class Decision(DecisionCols, Base):
    __tablename__ = "decisions"
    symbol: Mapped[str] = mapped_column(String(32), index=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False, index=True)


class ProviderResponse(ProviderResponseCols, Base):
    __tablename__ = "provider_responses"
    decision_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("decisions.id", ondelete="CASCADE"), index=True)


class Position(PositionCols, Base):
    __tablename__ = "positions"
    symbol: Mapped[str] = mapped_column(String(32), index=True)
    status: Mapped[str] = mapped_column(String(20), index=True)
    entry_tag: Mapped[str] = mapped_column(String(20), unique=True)


class OrderCharge(OrderChargeCols, Base):
    __tablename__ = "order_charges"
    __table_args__ = (UniqueConstraint("position_id", "leg", name="uq_order_charges_position_leg"),)
    position_id: Mapped[int] = mapped_column(BigInteger, index=True)
    trade_date: Mapped[date] = mapped_column(Date, index=True)
    status: Mapped[str] = mapped_column(String(12), index=True)


class DailySummary(Base):
    """One row per IST trading day and mode (LIVE / PAPER). Rebuilt from the
    order_charges and positions tables whenever that day changes. It is tiny
    and never archived, so the day-by-day history is kept for good."""

    __tablename__ = "daily_summaries"
    trade_date: Mapped[date] = mapped_column(Date, primary_key=True)
    mode: Mapped[str] = mapped_column(String(8), primary_key=True)  # LIVE | PAPER
    orders_executed: Mapped[int] = mapped_column(Integer, default=0)  # filled orders (entries + exits)
    buy_orders: Mapped[int] = mapped_column(Integer, default=0)
    sell_orders: Mapped[int] = mapped_column(Integer, default=0)
    orders_failed: Mapped[int] = mapped_column(Integer, default=0)  # entries rejected / cancelled
    turnover: Mapped[float] = mapped_column(Float, default=0.0)
    brokerage: Mapped[float] = mapped_column(Float, default=0.0)
    stt: Mapped[float] = mapped_column(Float, default=0.0)
    exchange_txn_charge: Mapped[float] = mapped_column(Float, default=0.0)
    sebi_charge: Mapped[float] = mapped_column(Float, default=0.0)
    stamp_duty: Mapped[float] = mapped_column(Float, default=0.0)
    gst: Mapped[float] = mapped_column(Float, default=0.0)
    dp_charge: Mapped[float] = mapped_column(Float, default=0.0)
    total_charges: Mapped[float] = mapped_column(Float, default=0.0)
    charges_pending: Mapped[int] = mapped_column(Integer, default=0)  # filled orders still waiting for charges
    charges_estimated: Mapped[int] = mapped_column(Integer, default=0)  # orders whose charges are estimates
    positions_opened: Mapped[int] = mapped_column(Integer, default=0)
    positions_closed: Mapped[int] = mapped_column(Integer, default=0)
    winners: Mapped[int] = mapped_column(Integer, default=0)  # closed with gross P&L > 0
    losers: Mapped[int] = mapped_column(Integer, default=0)
    gross_pnl: Mapped[float] = mapped_column(Float, default=0.0)  # of positions closed this day
    net_pnl: Mapped[float] = mapped_column(Float, default=0.0)  # gross_pnl - total_charges paid this day
    updated_at: Mapped[datetime] = _now_col()


class JournalOutcome:
    """How an evaluation of one stock ended."""

    PLACED = "PLACED"  # order sent (live) or paper position opened
    REJECTED = "REJECTED"  # AI wanted a trade but a gate / product / risk rule blocked it
    NO_TRADE = "NO_TRADE"  # the AI panel did not agree on a trade
    IGNORED = "IGNORED"  # filtered before the AI (low urgency, duplicate story)
    FAILED = "FAILED"  # data/AI never available, or the broker rejected the order
    RETRY = "RETRY"  # one attempt that will be retried (AI unavailable); kept for model reliability stats


class JournalVerdict:
    """Hindsight label, set after the market moved (see services/journal.py)."""

    GOOD_TRADE = "GOOD_TRADE"  # placed and made money (net of charges when known)
    BAD_TRADE = "BAD_TRADE"
    SAVED_LOSS = "SAVED_LOSS"  # not placed, and its stop loss would have been hit first
    MISSED_PROFIT = "MISSED_PROFIT"  # not placed, and its target would have been hit first
    CORRECT_SKIP = "CORRECT_SKIP"  # no trade proposed, and the stock did not move much
    MISSED_MOVE = "MISSED_MOVE"  # no trade proposed, but the stock moved a lot
    NEUTRAL = "NEUTRAL"  # neither level hit and the move was small


class TradeJournal(Base):
    """One row per final evaluation of a stock: what was decided, every factor and
    check behind it, and (later) what the market did. Never archived: it is the
    data set for judging how well the AI and the rules work."""

    __tablename__ = "trade_journal"
    id: Mapped[int] = mapped_column(BigId, primary_key=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    trade_date: Mapped[date] = mapped_column(Date, index=True)
    mode: Mapped[str] = mapped_column(String(8))  # LIVE | PAPER
    symbol: Mapped[str] = mapped_column(String(32), index=True)
    stage: Mapped[str] = mapped_column(String(12))  # GATE | FILTER | POSITION | DATA | AI | PRODUCT | RISK | EXECUTION
    outcome: Mapped[str] = mapped_column(String(10), index=True)
    reason_code: Mapped[str | None] = mapped_column(String(64), index=True)
    explanation: Mapped[str | None] = mapped_column(Text)
    # news
    alert_ids: Mapped[list[int]] = mapped_column(JSONType, default=list)
    news_titles: Mapped[list[str]] = mapped_column(JSONType, default=list)
    event_type: Mapped[str | None] = mapped_column(String(40))
    urgency_score: Mapped[float | None] = mapped_column(Float)
    sentiment_score: Mapped[float | None] = mapped_column(Float)
    deferred: Mapped[bool] = mapped_column(Boolean, default=False)
    decision_id: Mapped[int | None] = mapped_column(BigInteger)
    position_id: Mapped[int | None] = mapped_column(BigInteger)
    prompt_version: Mapped[str | None] = mapped_column(String(16))
    # AI panel
    votes_total: Mapped[int] = mapped_column(Integer, default=0)
    votes_valid: Mapped[int] = mapped_column(Integer, default=0)
    votes_buy: Mapped[int] = mapped_column(Integer, default=0)
    votes_sell: Mapped[int] = mapped_column(Integer, default=0)
    votes_no_trade: Mapped[int] = mapped_column(Integer, default=0)
    votes_news_invalid: Mapped[int] = mapped_column(Integer, default=0)
    ai_action: Mapped[str | None] = mapped_column(String(10))  # consensus: BUY | SELL | NO_TRADE
    ai_reason: Mapped[str | None] = mapped_column(String(32))
    ai_confidence: Mapped[float | None] = mapped_column(Float)
    proposed_side: Mapped[str | None] = mapped_column(String(4))  # majority side, else the most-voted side
    # trade parameters (proposed, whether or not placed)
    product: Mapped[str | None] = mapped_column(String(10))
    product_reason: Mapped[str | None] = mapped_column(String(32))
    ltp: Mapped[float | None] = mapped_column(Float)
    stop_loss: Mapped[float | None] = mapped_column(Float)
    target: Mapped[float | None] = mapped_column(Float)
    reward_risk: Mapped[float | None] = mapped_column(Float)
    sl_atr_multiple: Mapped[float | None] = mapped_column(Float)
    quantity: Mapped[int | None] = mapped_column(Integer)
    capital_used: Mapped[float | None] = mapped_column(Float)
    # key market factors (flattened for easy grouping; full detail in `factors`)
    rsi_15m: Mapped[float | None] = mapped_column(Float)
    atr_15m_pct: Mapped[float | None] = mapped_column(Float)
    vwap_dist_pct: Mapped[float | None] = mapped_column(Float)
    change_pct: Mapped[float | None] = mapped_column(Float)
    relative_volume: Mapped[float | None] = mapped_column(Float)
    checks: Mapped[list[dict[str, Any]]] = mapped_column(JSONType, default=list)  # every rule with value / required / passed
    factors: Mapped[dict[str, Any] | None] = mapped_column(JSONType)  # indicators, patterns, flags, budget
    # what happened next (filled by the journal job after the close)
    outcome_status: Mapped[str] = mapped_column(String(12), default="PENDING")  # PENDING | DONE | UNAVAILABLE
    outcome_attempts: Mapped[int] = mapped_column(Integer, default=0)
    ref_price: Mapped[float | None] = mapped_column(Float)  # ltp at decision, else the next candle's open
    move_15m_pct: Mapped[float | None] = mapped_column(Float)
    move_60m_pct: Mapped[float | None] = mapped_column(Float)
    move_close_pct: Mapped[float | None] = mapped_column(Float)
    max_up_pct: Mapped[float | None] = mapped_column(Float)  # highest high after the decision, same day
    max_down_pct: Mapped[float | None] = mapped_column(Float)
    shadow_result: Mapped[str | None] = mapped_column(String(14))  # TARGET_FIRST | STOP_FIRST | NEITHER
    shadow_pnl_pct: Mapped[float | None] = mapped_column(Float)  # proposed side, exit at target / stop / close
    trade_gross_pnl: Mapped[float | None] = mapped_column(Float)
    trade_charges: Mapped[float | None] = mapped_column(Float)
    trade_net_pnl: Mapped[float | None] = mapped_column(Float)
    trade_exit_reason: Mapped[str | None] = mapped_column(String(24))
    verdict: Mapped[str | None] = mapped_column(String(14), index=True)
    outcome_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    updated_at: Mapped[datetime] = _now_col()


class JournalVote(Base):
    """What each AI model answered in a journaled evaluation, scored once the market moved."""

    __tablename__ = "journal_votes"
    id: Mapped[int] = mapped_column(BigId, primary_key=True)
    journal_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("trade_journal.id", ondelete="CASCADE"), index=True)
    provider: Mapped[str] = mapped_column(String(32), index=True)
    model: Mapped[str] = mapped_column(String(160), index=True)
    valid: Mapped[bool] = mapped_column(Boolean, default=False)
    error: Mapped[str | None] = mapped_column(Text)
    latency_ms: Mapped[int | None] = mapped_column(Integer)
    news_valid: Mapped[bool | None] = mapped_column(Boolean)
    action: Mapped[str | None] = mapped_column(String(10))
    product: Mapped[str | None] = mapped_column(String(10))
    confidence: Mapped[float | None] = mapped_column(Float)
    stop_loss: Mapped[float | None] = mapped_column(Float)
    target: Mapped[float | None] = mapped_column(Float)
    reasoning: Mapped[str | None] = mapped_column(Text)
    agreed_with_panel: Mapped[bool | None] = mapped_column(Boolean)  # same action as the consensus
    correct: Mapped[bool | None] = mapped_column(Boolean)  # direction right within 60 min (None = too small to judge)


class ExitVerdict:
    """Hindsight label for an exit review (moves are measured in the position's favour)."""

    GOOD_EXIT = "GOOD_EXIT"  # exited, then the price moved against the position
    EARLY_EXIT = "EARLY_EXIT"  # exited, then the price kept moving in the position's favour
    GOOD_HOLD = "GOOD_HOLD"  # held, then the price moved in the position's favour
    BAD_HOLD = "BAD_HOLD"  # held, then the price moved against the position
    PROTECTED = "PROTECTED"  # tightened stop was hit and the price stayed beyond it
    STOPPED_EARLY = "STOPPED_EARLY"  # tightened stop was hit, then the price recovered past it
    NEUTRAL = "NEUTRAL"  # the move was too small to judge / tightened stop never hit


class ExitJournal(Base):
    """One row per review of an open position: hold, tighten or exit, why, and
    (later) what the price did next. Never archived."""

    __tablename__ = "exit_journal"
    id: Mapped[int] = mapped_column(BigId, primary_key=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    trade_date: Mapped[date] = mapped_column(Date, index=True)
    mode: Mapped[str] = mapped_column(String(8))  # LIVE | PAPER
    position_id: Mapped[int] = mapped_column(BigInteger, index=True)
    decision_id: Mapped[int | None] = mapped_column(BigInteger)
    symbol: Mapped[str] = mapped_column(String(32), index=True)
    side: Mapped[str] = mapped_column(String(4))  # the position's side
    product: Mapped[str] = mapped_column(String(8))
    quantity: Mapped[int] = mapped_column(Integer)
    trigger: Mapped[str] = mapped_column(String(8))  # RULE | AI | MANUAL | DATA
    action: Mapped[str] = mapped_column(String(12), index=True)  # EXIT | HOLD | TIGHTEN_SL
    reason_code: Mapped[str | None] = mapped_column(String(40), index=True)
    explanation: Mapped[str | None] = mapped_column(Text)
    # position at the time of the review
    entry_price: Mapped[float | None] = mapped_column(Float)
    ltp: Mapped[float | None] = mapped_column(Float)
    stop_loss: Mapped[float | None] = mapped_column(Float)  # before any change
    target: Mapped[float | None] = mapped_column(Float)
    new_stop_loss: Mapped[float | None] = mapped_column(Float)
    unrealized_pnl: Mapped[float | None] = mapped_column(Float)
    pnl_pct: Mapped[float | None] = mapped_column(Float)  # in the position's favour
    held_minutes: Mapped[int | None] = mapped_column(Integer)
    horizon_minutes: Mapped[int | None] = mapped_column(Integer)
    # AI panel
    votes_total: Mapped[int] = mapped_column(Integer, default=0)
    votes_valid: Mapped[int] = mapped_column(Integer, default=0)
    votes_exit: Mapped[int] = mapped_column(Integer, default=0)
    votes_hold: Mapped[int] = mapped_column(Integer, default=0)
    votes_tighten: Mapped[int] = mapped_column(Integer, default=0)
    ai_action: Mapped[str | None] = mapped_column(String(12))  # the panel's consensus before safety checks
    ai_reason: Mapped[str | None] = mapped_column(String(32))
    ai_confidence: Mapped[float | None] = mapped_column(Float)
    rsi_15m: Mapped[float | None] = mapped_column(Float)
    vwap_dist_pct: Mapped[float | None] = mapped_column(Float)
    checks: Mapped[list[dict[str, Any]]] = mapped_column(JSONType, default=list)
    factors: Mapped[dict[str, Any] | None] = mapped_column(JSONType)
    # what happened next (after the close); moves are signed in the position's favour
    outcome_status: Mapped[str] = mapped_column(String(12), default="PENDING")
    outcome_attempts: Mapped[int] = mapped_column(Integer, default=0)
    move_15m_pct: Mapped[float | None] = mapped_column(Float)
    move_60m_pct: Mapped[float | None] = mapped_column(Float)
    move_close_pct: Mapped[float | None] = mapped_column(Float)
    max_favorable_pct: Mapped[float | None] = mapped_column(Float)
    max_adverse_pct: Mapped[float | None] = mapped_column(Float)
    new_stop_hit: Mapped[bool | None] = mapped_column(Boolean)
    verdict: Mapped[str | None] = mapped_column(String(14), index=True)
    outcome_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    updated_at: Mapped[datetime] = _now_col()


class ExitJournalVote(Base):
    __tablename__ = "exit_journal_votes"
    id: Mapped[int] = mapped_column(BigId, primary_key=True)
    exit_journal_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("exit_journal.id", ondelete="CASCADE"), index=True)
    provider: Mapped[str] = mapped_column(String(32), index=True)
    model: Mapped[str] = mapped_column(String(160), index=True)
    valid: Mapped[bool] = mapped_column(Boolean, default=False)
    error: Mapped[str | None] = mapped_column(Text)
    latency_ms: Mapped[int | None] = mapped_column(Integer)
    action: Mapped[str | None] = mapped_column(String(12))
    confidence: Mapped[float | None] = mapped_column(Float)
    new_stop_loss: Mapped[float | None] = mapped_column(Float)
    reasoning: Mapped[str | None] = mapped_column(Text)
    agreed_with_panel: Mapped[bool | None] = mapped_column(Boolean)
    correct: Mapped[bool | None] = mapped_column(Boolean)  # from the 60-min move in the position's favour


class Notification(NotificationCols, Base):
    __tablename__ = "notifications"
    dedupe_key: Mapped[str | None] = mapped_column(String(160), unique=True)


class RuntimeSetting(Base):
    """Settings changed through the API at runtime (trading flags)."""

    __tablename__ = "runtime_settings"
    key: Mapped[str] = mapped_column(String(64), primary_key=True)
    value: Mapped[Any] = mapped_column(JSONType)
    updated_at: Mapped[datetime] = _now_col()


class ConsumerState(Base):
    __tablename__ = "consumer_state"
    key: Mapped[str] = mapped_column(String(64), primary_key=True)
    value: Mapped[str] = mapped_column(Text)
    updated_at: Mapped[datetime] = _now_col()


# --------------------------------------------------------------------------- #
# Archive twins (same columns + archived_at, no constraints beyond the PK)
# --------------------------------------------------------------------------- #


class _Archived:
    archived_at: Mapped[datetime] = _now_col()


class AlertArchive(AlertCols, _Archived, Base):
    __tablename__ = "alerts_archive"
    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)


class AlertTickerArchive(AlertTickerCols, _Archived, Base):
    __tablename__ = "alert_tickers_archive"
    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)
    alert_id: Mapped[int] = mapped_column(BigInteger, index=True)


class DecisionArchive(DecisionCols, _Archived, Base):
    __tablename__ = "decisions_archive"
    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)


class ProviderResponseArchive(ProviderResponseCols, _Archived, Base):
    __tablename__ = "provider_responses_archive"
    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)
    decision_id: Mapped[int] = mapped_column(BigInteger, index=True)


class PositionArchive(PositionCols, _Archived, Base):
    __tablename__ = "positions_archive"
    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)


class OrderChargeArchive(OrderChargeCols, _Archived, Base):
    __tablename__ = "order_charges_archive"
    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)
    position_id: Mapped[int] = mapped_column(BigInteger, index=True)
    trade_date: Mapped[date] = mapped_column(Date, index=True)


class NotificationArchive(NotificationCols, _Archived, Base):
    __tablename__ = "notifications_archive"
    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)


# (working model, archive model) in the order rows must be moved
ARCHIVE_PAIRS = [
    (AlertTicker, AlertTickerArchive),
    (Alert, AlertArchive),
    (ProviderResponse, ProviderResponseArchive),
    (Decision, DecisionArchive),
    (OrderCharge, OrderChargeArchive),
    (Position, PositionArchive),
    (Notification, NotificationArchive),
]
