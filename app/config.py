"""Settings loaded from environment / ../.env, shared by all services (see .env.example for every variable)."""

from __future__ import annotations

import json
from datetime import time
from functools import lru_cache
from pathlib import Path
from typing import Annotated, Any, Literal

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict

BASE_DIR = Path(__file__).resolve().parent.parent

NIFTY_50 = (
    "ADANIENT ADANIPORTS APOLLOHOSP ASIANPAINT AXISBANK BAJAJ-AUTO BAJAJFINSV BAJFINANCE BEL BHARTIARTL CIPLA "
    "COALINDIA DRREDDY EICHERMOT ETERNAL GRASIM HCLTECH HDFCBANK HDFCLIFE HINDALCO HINDUNILVR ICICIBANK INDIGO "
    "INFY ITC JIOFIN JSWSTEEL KOTAKBANK LT M&M MARUTI MAXHEALTH NESTLEIND NTPC ONGC POWERGRID RELIANCE SBILIFE "
    "SBIN SHRIRAMFIN SUNPHARMA TATACONSUM TATASTEEL TCS TECHM TITAN TMPV TRENT ULTRACEMCO WIPRO"
).split()


def _split_csv(value: Any) -> Any:
    if isinstance(value, str):
        return [v.strip() for v in value.split(",") if v.strip()]
    return value


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=BASE_DIR.parent / ".env", env_file_encoding="utf-8", extra="ignore")

    # --- Service -----------------------------------------------------------
    log_level: str = "INFO"
    service_api_key: str = Field(default="", description="X-API-Key shared by all services (empty = open)")
    timezone: str = "Asia/Kolkata"

    # --- Infrastructure ----------------------------------------------------
    # The database all services share; this one keeps its tables in its own schema (app.db.SCHEMA).
    database_url: str = "postgresql+asyncpg://postgres:postgres@localhost:5432/postgres"
    db_pool_size: int = 10
    db_max_overflow: int = 5
    migrate_on_start: bool = True
    redis_url: str = "redis://localhost:6379/0"

    # --- Alert intake (Redis Stream written by news-signals) ---------------
    alert_stream: str = "news:trading_signals:stream"
    consumer_group: str = "ai-decision"
    consumer_name: str = "ai-decision-1"
    stream_block_ms: int = 5000
    stream_reclaim_idle_ms: int = 60_000

    # Activity log, read by logging-service (empty = off)
    activity_stream: str = "activity:events"

    # Safety net: re-read news-signals' REST API for alerts the stream missed
    news_api_url: str = "http://localhost:8080"
    alert_backfill_enabled: bool = True
    alert_backfill_interval_minutes: int = 15
    alert_backfill_overlap_minutes: int = 10
    alert_backfill_initial_hours: int = 24
    alert_sentiment_threshold: float = 0.70  # same setting news-signals uses

    # --- kite-connect-analysis ---------------------------------------------
    # Authenticated with service_api_key, which all services share.
    kite_api_url: str = "http://localhost:8001"  # without /api/v1
    kite_timeout_seconds: float = 20.0
    exchange: str = "NSE"

    # --- analysis-service (all technical analysis) ---------------------------
    # Authenticated with service_api_key, which all services share.
    analysis_api_url: str = "http://localhost:8002"  # without /api/v1
    analysis_timeout_seconds: float = 60.0  # indicators and signals; a stock's first use downloads its history
    analysis_extra_timeout_seconds: float = 15.0  # levels, relative strength, futures, market: skipped when slower
    analysis_exit_timeout_seconds: float = 10.0  # exit checks: a stop loss must not wait for analysis
    analysis_max_age_minutes: int = 45  # no decision when the last 15-minute candle is older
    analysis_market_ttl_seconds: int = 300  # Dow Theory and breadth are shared by all stocks for this long
    benchmark_symbol: str = "NSE:NIFTY 50"
    dow_symbols: Annotated[list[str], NoDecode] = Field(default_factory=lambda: ["NSE:NIFTY 50", "NSE:NIFTY BANK"])
    breadth_symbols: Annotated[list[str], NoDecode] = Field(default_factory=lambda: list(NIFTY_50))

    # --- Market calendar ---------------------------------------------------
    holidays_file: Path = BASE_DIR / "config" / "nse_holidays.yaml"
    market_open: time = time(9, 15)
    market_close: time = time(15, 30)
    no_new_entry_after: time = time(14, 45)
    pre_open_run_time: time = time(9, 0)
    deferred_run_time: time = time(9, 20)
    intraday_square_off_time: time = time(15, 15)

    # --- Evaluation --------------------------------------------------------
    dispatch_interval_seconds: int = 30
    max_concurrent_evaluations: int = 3
    deferred_max_stocks: int = 30  # strongest stocks kept for the 09:20 run (0 = all)
    cluster_dedup_hours: int = 6
    min_urgency: float = 0.0
    max_data_retries: int = 5
    data_retry_minutes: int = 3
    intraday_scan_days: int = 5
    daily_scan_days: int = 400
    prompt_version: str = "v2"

    # --- Consensus ---------------------------------------------------------
    consensus_min_valid_votes: int = 2
    consensus_min_agree_votes: int = 2
    consensus_min_agree_ratio: float = 0.5  # agreeing share of valid votes must be strictly greater
    consensus_min_confidence: float = 0.65
    consensus_veto_ratio: float = 0.33  # share of valid votes calling the news invalid that blocks a trade
    consensus_veto_confidence: float = 0.7

    # --- Money & risk ------------------------------------------------------
    dry_run: bool = True
    capital_usage_pct: float = 10.0  # max share of the currently available funds one trade may use
    max_open_positions: int = 10  # max trades open at the same time
    max_daily_loss_pct: float = 2.0  # of the account value; no new entries for the day once reached
    min_reward_risk: float = 1.5
    min_sl_atr_multiple: float = 0.5
    max_sl_atr_multiple: float = 3.0
    min_analysis_agreement: float = 0.5  # share of analysis signals that must point the trade's way (0 = rule off)
    # Market direction: no BUY while the index is down this % or more on the day, no SELL while it is up
    # as much (0 = rule off).
    market_direction_pct: float = 0.25
    market_index_symbol: str = "NIFTY 50"
    min_traded_value_crore: float = 10.0  # average daily traded value, Rs crore (0 = rule off)
    max_spread_pct: float = 0.15  # gap between best buy and sell price (0 = rule off)
    block_reentry_after_stop: bool = True  # a stock whose stop loss was hit is left alone for the day
    broker_stop_orders: bool = True  # live trades: keep a stop-loss order at the broker
    order_fill_wait_seconds: float = 10.0
    order_market_protection: float | None = None  # passed to Kite for MARKET orders when set

    # --- Exits -------------------------------------------------------------
    exit_check_interval_minutes: int = 3
    intraday_max_hold_factor: float = 2.0  # hard exit after this x the AI's time horizon
    delivery_max_hold_days: int = 10

    # --- Charges -----------------------------------------------------------
    # Exact charges come from Kite's contract-note calculator (via kite-connect-analysis).
    # The rate card below is used only when Kite can't be reached: always for paper
    # trades, and for live orders after CHARGES_KITE_MAX_ATTEMPTS failures. Rows built
    # from it are marked ESTIMATED. Defaults are Zerodha's NSE equity rates; check them
    # against your broker's current charges page.
    charges_check_interval_minutes: int = 5
    charges_kite_max_attempts: int = 5
    charge_brokerage_intraday_pct: float = 0.03  # of turnover, capped at CHARGE_BROKERAGE_MAX per order
    charge_brokerage_max: float = 20.0
    charge_brokerage_delivery_pct: float = 0.0
    charge_stt_intraday_sell_pct: float = 0.025
    charge_stt_delivery_pct: float = 0.1  # on both buy and sell
    charge_exchange_txn_pct: float = 0.00297  # NSE
    charge_sebi_per_crore: float = 10.0
    charge_stamp_intraday_buy_pct: float = 0.003
    charge_stamp_delivery_buy_pct: float = 0.015
    charge_gst_pct: float = 18.0  # on brokerage + exchange + SEBI charges
    dp_charge_per_scrip: float = 15.34  # per scrip per day on delivery sells, incl. GST; Kite's note leaves it out

    # --- Decision journal (model analysis) ----------------------------------
    # After the close, each journaled evaluation is scored against what the price did next.
    journal_outcome_interval: str = "5minute"  # candle size used to replay the rest of the day
    journal_flat_move_pct: float = 0.3  # a 60-min move smaller than this is too small to judge a BUY/SELL call
    journal_big_move_pct: float = 1.0  # a 60-min move at least this big means a skipped stock "moved a lot"
    journal_outcome_max_attempts: int = 3  # candle fetches before an outcome is marked UNAVAILABLE

    # --- Retention ---------------------------------------------------------
    retention_days: int = 7
    archive_hour: int = 2
    archive_batch_size: int = 5000

    # --- Notifications -----------------------------------------------------
    email_notifications_enabled: bool = False  # channel is a placeholder until email is wired up
    notification_email_to: str = ""

    # --- AI providers ------------------------------------------------------
    ai_timeout_seconds: float = 25.0
    ai_max_concurrency: int = 8
    ai_model_refresh_hours: int = 6
    ai_rate_limit_cooldown_seconds: int = 60

    # Claude (Anthropic). Paid; the key comes from platform.claude.com. No key = not used.
    anthropic_enabled: bool = True
    anthropic_api_key: str = ""
    anthropic_base_url: str = "https://api.anthropic.com"
    anthropic_models: Annotated[list[str], NoDecode] = Field(default_factory=lambda: ["claude-opus-5-6", "claude-sonnet-5-6"])
    anthropic_effort: Literal["low", "medium", "high", "xhigh", "max"] = "medium"
    anthropic_timeout_seconds: float = 60.0  # these models think before they answer

    openrouter_enabled: bool = True
    openrouter_api_key: str = ""
    openrouter_base_url: str = "https://openrouter.ai/api/v1"
    openrouter_models: Annotated[list[str], NoDecode] = Field(default_factory=lambda: ["auto"])
    openrouter_max_models: int = 5
    openrouter_free_only: bool = True
    openrouter_include_regex: str = ""
    openrouter_exclude_regex: str = r"vision|image|audio|embed|guard"

    groq_enabled: bool = True
    groq_api_key: str = ""
    groq_base_url: str = "https://api.groq.com/openai/v1"
    groq_models: Annotated[list[str], NoDecode] = Field(default_factory=lambda: ["auto"])
    groq_max_models: int = 5
    groq_include_regex: str = ""
    groq_exclude_regex: str = r"whisper|guard|tts|playai|orpheus|distil|compound|safeguard|embed"

    gemini_enabled: bool = True
    gemini_api_key: str = ""
    gemini_base_url: str = "https://generativelanguage.googleapis.com/v1beta"
    gemini_models: Annotated[list[str], NoDecode] = Field(default_factory=lambda: ["auto"])
    gemini_max_models: int = 5
    gemini_include_regex: str = r"^gemini-"
    gemini_exclude_regex: str = r"embed|image|tts|live|audio|vision|exp|aqa|veo|imagen|robotics|computer-use|nano"

    # Future providers without code: JSON list of
    # {"name","kind":"openai"|"gemini"|"anthropic","base_url","api_key","models":[...]|["auto"],"max_models",...}
    ai_extra_providers: Annotated[list[dict[str, Any]], NoDecode] = Field(default_factory=list)

    @field_validator(
        "anthropic_models", "openrouter_models", "groq_models", "gemini_models", "dow_symbols", "breadth_symbols", mode="before"
    )
    @classmethod
    def _csv(cls, v: Any) -> Any:
        return _split_csv(v)

    @field_validator("ai_extra_providers", mode="before")
    @classmethod
    def _json_list(cls, v: Any) -> Any:
        if isinstance(v, str):
            return json.loads(v) if v.strip() else []
        return v

    @property
    def sync_database_url(self) -> str:
        return self.database_url.replace("+asyncpg", "+psycopg2").replace("+aiosqlite", "")

    @property
    def is_sqlite(self) -> bool:
        return self.database_url.startswith("sqlite")

    def provider_specs(self) -> list[dict[str, Any]]:
        """Every configured provider as a plain dict understood by app.ai.registry."""
        specs: list[dict[str, Any]] = [
            {
                "name": "anthropic",
                "kind": "anthropic",
                "enabled": self.anthropic_enabled and bool(self.anthropic_api_key),
                "api_key": self.anthropic_api_key,
                "base_url": self.anthropic_base_url,
                "models": self.anthropic_models,
                "timeout": self.anthropic_timeout_seconds,
                "effort": self.anthropic_effort,
            },
            {
                "name": "openrouter",
                "kind": "openai",
                "enabled": self.openrouter_enabled,
                "api_key": self.openrouter_api_key,
                "base_url": self.openrouter_base_url,
                "models": self.openrouter_models,
                "max_models": self.openrouter_max_models,
                "free_only": self.openrouter_free_only,
                "include_regex": self.openrouter_include_regex,
                "exclude_regex": self.openrouter_exclude_regex,
                "headers": {"X-Title": "ai-trade-decision-service"},
            },
            {
                "name": "groq",
                "kind": "openai",
                "enabled": self.groq_enabled,
                "api_key": self.groq_api_key,
                "base_url": self.groq_base_url,
                "models": self.groq_models,
                "max_models": self.groq_max_models,
                "include_regex": self.groq_include_regex,
                "exclude_regex": self.groq_exclude_regex,
            },
            {
                "name": "gemini",
                "kind": "gemini",
                "enabled": self.gemini_enabled,
                "api_key": self.gemini_api_key,
                "base_url": self.gemini_base_url,
                "models": self.gemini_models,
                "max_models": self.gemini_max_models,
                "include_regex": self.gemini_include_regex,
                "exclude_regex": self.gemini_exclude_regex,
            },
        ]
        for extra in self.ai_extra_providers:
            specs.append({"enabled": True, "max_models": 5, **extra})
        return specs


@lru_cache
def get_settings() -> Settings:
    return Settings()
