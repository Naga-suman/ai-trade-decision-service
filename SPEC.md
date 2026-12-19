# ai-trade-decision-service — Build Spec / Prompt

> Status: v2, built. Decisions in §14 are resolved.
>
> Changes in v2: every alert is stored and given a status. Alerts that arrive outside market hours are
> deferred and re-analysed at market open. Delivery moved from Redis Pub/Sub to Redis Streams so that no alert
> is lost. Every order, entry or exit, is checked against fresh indicators. A daily job deletes records
> older than 7 days.

## 1. Purpose

Receive every news alert that `news-signals` emits and store it **before doing anything else**. Then track it
through a clear status until it ends up as a placed order or a recorded reason why not. During market hours an
alert is evaluated straight away. Outside market hours it is saved as `DEFERRED` and evaluated again with fresh
market data at the next market open.

Evaluating an alert means three things:
- fetch indicators and market context from `analysis-service` and the quote from `kite-connect-analysis`
- ask OpenRouter, Gemini and Groq **in parallel**
- combine their answers, apply hard risk rules, then place the order through `kite-connect-analysis`

A scheduler runs **every 3 minutes** in market hours. It re-checks every position this service opened and
decides whether to close it.

The service **never talks to Zerodha directly**. All broker access goes through `kite-connect-analysis`.

## 2. Where it sits

```
news-signals ──XADD news:trading_signals:stream──▶ Redis Stream ──consumer group "ai-decision"──▶ ai-trade-decision-service
             └─PUBLISH news:trading_signals (kept for other listeners / UI)                         │
                                                                                                  ├─ analysis-service (all technical analysis)
                                                                                                  ├─ kite /market/quote, /portfolio/positions
                                                                                                  ├─ kite /orders/place
                                                                                                  └─ OpenRouter ║ Gemini ║ Groq (parallel)
```

## 3. Tech stack (same as the sibling services)

Python 3.12 with asyncio, FastAPI, `redis.asyncio`, `httpx.AsyncClient`, pydantic v2 and pydantic-settings,
SQLAlchemy 2 async with PostgreSQL, APScheduler with cron triggers in `Asia/Kolkata`, pytest, respx and ruff.
Settings come from `.env`, which is never committed. Calls to kite-connect-analysis send `X-API-Key`.

## 4. Guaranteed delivery: no alert is missed

Pub/Sub drops any message that arrives while there is no subscriber, so this service reads from a **Redis Stream**.

**Change needed in news-signals (small and backward compatible):** `RedisAlertPublisher.publish` also runs
`XADD news:trading_signals:stream MAXLEN ~ 100000 * payload=<json>`. It keeps the existing `PUBLISH`.

**Consumer side:**
1. On startup, run `XGROUP CREATE news:trading_signals:stream ai-decision $ MKSTREAM`, ignoring BUSYGROUP if the group already exists.
2. Loop `XREADGROUP GROUP ai-decision <instance-id> BLOCK 5000 COUNT 50 STREAMS ... >`.
3. For each message, **insert the alert into Postgres first**, then `XACK`. If the insert fails, don't ACK, so the message stays pending and is retried.
4. On startup and every minute, use `XAUTOCLAIM` to take over messages that have sat pending for more than 60 s,
   for example after a crash between read and ACK.
5. The insert is idempotent (`UNIQUE(article_id)`), so a redelivered message is a no-op that is still ACKed.

**Safety net (catch-up):** news-signals already has `GET /articles/latest?since_field=ingested_at`. On startup and every
15 minutes, ask it for articles ingested since the last alert received, minus a 10-minute overlap. Store any
article whose `article_id` is missing as an alert with `source=BACKFILL`. This also covers the case where the stream was trimmed.

**Crash recovery:** on startup, any alert or alert-ticker left in `EVALUATING` is reset to `PENDING`, or to
`DEFERRED` if the market is closed, so that it runs again. Because orders are idempotent (§7 step 7), a retry never places a second order.

## 5. Alert lifecycle and status

**An alert is never dropped.** Every alert is stored, and every decision about it is a status plus a reason.
An alert can name several tickers, so status is tracked **per ticker** (`alert_tickers`) and the alert's own status is derived from them.

### Per-ticker status (`alert_tickers.status`)

| status | meaning |
|---|---|
| `PENDING` | stored, waiting to be evaluated now |
| `DEFERRED` | received outside market hours; waiting for the market-open run |
| `EVALUATING` | being processed |
| `IGNORED` | filtered out by a rule: `DUPLICATE_CLUSTER`, `LOW_URGENCY`, `STALE`, `NO_NEW_ENTRY_WINDOW`, `UNKNOWN_SYMBOL`, `MERGED` (folded into another alert for the same stock) |
| `NO_TRADE` | the AI consensus said don't trade, or the news was judged invalid |
| `REJECTED_RISK` | the AIs agreed on a trade but a risk rule blocked it (the reason is stored) |
| `DATA_UNAVAILABLE` | analysis or quote failed after retries; retried automatically up to `MAX_DATA_RETRIES` |
| `DRY_RUN` | would have placed an order, but `DRY_RUN=true` |
| `ORDER_PLACED` | order accepted by kite; `order_id` and `position_id` stored |
| `ORDER_FAILED` | kite rejected the order (the error is stored) |

### Alert status (`alerts.status`), derived from its tickers

`RECEIVED` → `DEFERRED` | `PROCESSING` → `COMPLETED`. The `alerts` row also carries `order_placed: bool`
(true if any ticker reached `ORDER_PLACED`) and `outcome_summary`, for example `"INFY: ORDER_PLACED, TCS: NO_TRADE"`.

An alert with **no tickers** is still stored, with status `COMPLETED` and outcome `NO_TICKERS`.

## 6. Market calendar and routing

- Market hours: 09:15–15:30 IST, Monday to Friday, excluding the NSE holidays listed in `config/nse_holidays.yaml`,
  which is edited once a year.
- **Routing on receipt:**
  - If the market is open and it is before `NO_NEW_ENTRY_AFTER` (14:45), set `PENDING` and evaluate now.
  - If the market is open but it is after 14:45, set `DEFERRED`. The news is held for the next session rather than ignored.
  - If the market is closed (night, weekend or holiday), set `DEFERRED`.
- The staleness rule (`MAX_NEWS_AGE_MINUTES`) applies **only to alerts handled live**. Deferred alerts are
  never marked stale; at the open the AI decides whether they still matter (see §8).

## 7. Entry flow (live alerts, per ticker)

1. **Dedupe**. If the same `cluster_id` already reached a decision for this ticker within `CLUSTER_DEDUP_HOURS`,
   set `IGNORED/DUPLICATE_CLUSTER`. If `urgency_score < MIN_URGENCY` and the alert is not breaking, set `IGNORED/LOW_URGENCY`.
2. **Analysis is required**: fetch these at the same time.
   - from analysis-service: scans and signals on 15-minute and daily candles, intraday levels, relative strength,
     futures open interest, and the market's Dow Theory and breadth (see README, "Analysis")
   - `quote` from kite-connect-analysis
   If the quote, the 15-minute scan or the 15-minute signals fail, or the candles are old, set `DATA_UNAVAILABLE`.
   **No AI call is made and no order is placed without them.** A job retries it every 3 min, up to `MAX_DATA_RETRIES`.
3. **Indicator snapshot**: the scan's indicators are SMA/EMA, RSI, MACD, Stochastic, ATR, Bollinger, VWAP and OBV, plus
   its candlestick, chart and harmonic patterns. Values derived locally (`indicators/derived.py`) are:
   - % distance from VWAP and from EMA20
   - gap % versus the previous close
   - volume versus the 20-day average
   - ATR %
   The snapshot is saved on the decision.
4. **Prompt** `prompts/entry_v2.md` contains the news, the indicator snapshot with the analysis summary, the quote, and how old the news is.
   The reply is **JSON only**, `AIEntryVerdict`:
   ```json
   {"news_valid": true, "news_relevant_to_symbol": true, "already_priced_in": false,
    "action": "BUY|SELL|NO_TRADE", "confidence": 0.0, "entry_price": 0, "stop_loss": 0, "target": 0,
    "time_horizon_minutes": 60, "reasoning": "<=400 chars"}
   ```
5. **Parallel AI calls**: `asyncio.gather` over the enabled providers. Each has its own timeout (20 s) and one
   retry on 429 or 5xx. A provider that fails or returns invalid JSON counts as **abstain**.
6. **Consensus** (pluggable; default `MajorityConsensus`):
   - At least 2 valid responses agree on the same action ≠ NO_TRADE.
   - Their mean confidence is at least 0.65.
   - Any `news_valid=false` with confidence ≥ 0.7 is a veto.
   - Price levels are the median of the agreeing providers' values.
7. **Risk gate** (hard rules in code; the AI can't override them):
   - Kill switch, `TRADING_ENABLED`, and `DRY_RUN` (default true).
   - No existing position in the symbol, and fewer than `MAX_OPEN_POSITIONS` open.
   - Daily loss stays above `-MAX_DAILY_LOSS`.
   - SL is on the correct side, SL distance is within 0.5–3×ATR, and reward:risk ≥ 1.5.
   - At least half of the directional analysis signals point the trade's way (`ANALYSIS_DISAGREES`).
   - The **service** calculates quantity:
     `qty = floor(min(RISK_PER_TRADE_RUPEES / |entry−SL|, MAX_POSITION_VALUE / LTP))`.
8. **Execute**: MARKET order with `tag="aitd-<decision_id>"`. Before sending, check that this decision has no
   order yet (idempotent). Save a `managed_positions` row, then set `ORDER_PLACED` or `ORDER_FAILED`.

## 8. Market-open run for deferred alerts

Deferred alerts are **re-analysed from scratch with fresh data**. The analysis from when the news arrived is never reused.

| time (IST, trading days) | job |
|---|---|
| 09:00 (pre-open) | **Preparation.** Load all `DEFERRED` tickers. Group them **per stock**, so several alerts about INFY over a weekend become one evaluation that includes all of their news. Fetch the daily scan and the pre-open quote. Ask the AIs for a first read on whether the news still matters after the expected gap. Save the result as a `pre_open` decision. **No orders.** |
| 09:20 (`DEFERRED_RUN_TIME`, after the first 5-minute candle) | **Execution run.** For each stock group, run the full §7 flow with fresh 15-minute indicators, the live quote and the pre-open read. The prompt says clearly that the news is from yesterday, the weekend or a holiday, and asks whether the gap has already priced it in. One group places at most one order. The other alerts in the group are linked to the same decision and given the same final status (or `IGNORED/MERGED`). |

- Groups are processed in order of highest `urgency_score`. `MAX_OPEN_POSITIONS` still applies, and any group
  that doesn't fit gets `REJECTED_RISK/MAX_POSITIONS`.
- If the service is down at 09:20, the run happens as soon as it starts, provided it is still before `NO_NEW_ENTRY_AFTER`.
  After that time, the alerts stay `DEFERRED` until the next session.
- A deferred alert older than `MAX_DEFERRED_SESSIONS` (default 1 trading session) becomes `IGNORED/STALE`
  after its market-open run. That run always happens first, so the alert is not silently dropped.

## 9. Exit scheduler (every 3 minutes during market hours)

The job is guarded by a Postgres advisory lock. For each OPEN `managed_positions` row:
1. **Reconcile** with `/portfolio/positions`. If the broker already shows it flat, mark it `CLOSED_EXTERNAL`.
2. **Always fetch fresh indicators** (15-minute scan) and the quote. Every exit order is checked against indicators.
3. **Hard exits** need no AI call:
   - SL crossed
   - target crossed
   - at or after 15:15 for MIS
   - open longer than 2× the horizon

   These **still fetch indicators and record them**. If the analysis fails, a hard exit goes ahead anyway, because
   getting out on a stop-loss must not wait for analytics. The failure is logged on the position.
4. Otherwise the AI review runs in parallel (`prompts/exit_v2.md`, returning `AIExitVerdict` `HOLD|EXIT|TIGHTEN_SL`).
   EXIT needs a majority. TIGHTEN_SL can only move the stop-loss toward profit. If indicators are unavailable,
   the result is HOLD and the position is retried in 3 minutes.
5. **Exit order**: opposite side, same qty, MARKET. Record exit price, P&L, reason (SL/TARGET/TIME/AI_EXIT/MANUAL)
   and the indicator snapshot that was used.

## 10. Data retention: daily cleanup

- A cron job runs daily at 02:00 IST (`CLEANUP_CRON`). It deletes rows **older than `RETENTION_DAYS` (default 7)**,
  measured by `received_at` or `created_at`, from `alerts`, `alert_tickers`, `decisions` and `provider_responses`.
- **These are never deleted:** anything linked to an OPEN position, and alerts still `DEFERRED`, `PENDING` or `EVALUATING`.
- `managed_positions` that are closed follow the same 7-day rule unless `KEEP_TRADE_HISTORY=true`.
  The orders are also kept in kite-connect-analysis's ledger either way.
- Rows are deleted in batches of 5000. The job logs the counts deleted per table and also trims the Redis stream with `XTRIM MINID` to 7 days.

## 11. Designed to swap AI providers

```
app/ai/base.py        # LLMProvider protocol: name, model; async complete_json(system, user, schema) -> ProviderResult
app/ai/registry.py    # AI_PROVIDERS="openrouter,gemini,groq"
app/ai/providers/openai_compatible.py  # OpenRouter, Groq, and any future OpenAI-style API: config only
app/ai/providers/gemini.py
app/ai/consensus.py   # ConsensusStrategy: MajorityConsensus, WeightedConsensus
```
Each provider is configured with `AI_<NAME>_ENABLED / _API_KEY / _BASE_URL / _MODEL / _WEIGHT / _TIMEOUT`.
Business logic depends only on `LLMProvider`, `ConsensusStrategy` and `BrokerGateway`, never on a vendor SDK.
Prompts are versioned files, and every decision stores `prompt_version` and each provider's model.

## 12. Persistence (own PostgreSQL database)

| table | key columns |
|---|---|
| `alerts` | id, article_id UNIQUE, cluster_id, payload JSONB, source (STREAM/BACKFILL/MANUAL), received_at, received_in_market_hours, status, order_placed, outcome_summary |
| `alert_tickers` | id, alert_id, symbol, status, status_reason, decision_id, retry_count, updated_at |
| `decisions` | id, symbol, kind (LIVE/PRE_OPEN/DEFERRED_OPEN/EXIT), alert_ids[], indicator_snapshot JSONB, quote JSONB, consensus JSONB, risk_result JSONB, final_action, prompt_version |
| `provider_responses` | decision_id, provider, model, latency_ms, raw_text, parsed JSONB, error |
| `managed_positions` | symbol, side, qty, entry/SL/target, entry_order_id, exit_order_id, status, pnl, exit_reason, decision_id |
| `consumer_state` | last stream id / last backfill ingested_at (for the catch-up) |

## 13. Admin API

- `GET /health`: checks Redis, the stream consumer's lag and pending count, DB, kite, and each provider's config.
- `GET /alerts?status=&order_placed=&date=`: the main view, showing each alert with its per-ticker status.
- `GET /alerts/{id}`: the alert with its tickers, decisions and every provider response.
- `POST /alerts/{id}/reprocess`: re-run one alert by hand.
- `GET /positions?status=OPEN`, `POST /positions/{id}/close`
- `POST /kill-switch`: stops new entries. Exits keep running.
- `POST /evaluate` with a payload and `dry_run`: for testing.

## 14. Decisions (resolved 2026-12-13, built in v1)

1. **Product**: both supported, switched at runtime with `PUT /api/v1/settings/trading`
   (`intraday_enabled`, `delivery_enabled`). If both are on, the AI panel picks per trade. SELL is always intraday.
2. **Money**: each trade may use at most 10% of the funds available when it is placed (`CAPITAL_USAGE_PCT`).
   `MAX_OPEN_POSITIONS` (10) caps how many trades are open at once. When the funds can't buy one share, the trade is
   `REJECTED_RISK/INSUFFICIENT_FUNDS` and an `INSUFFICIENT_FUNDS` notification is raised. It is stored in the DB;
   the email channel is a placeholder to wire up later.
3. **Consensus**: strict majority of valid votes (2 of 3 passes), mean confidence ≥ 0.65.
4. **Models**: every available model per provider (`*_MODELS=auto`, capped by `*_MAX_MODELS`). Each model is one voter.
5. **Retention**: rows are **moved** to `*_archive` tables with the same columns (plus `archived_at`) after 7 days,
   never deleted.
6. **Deferred timing**: 09:00 pre-open read (no orders), 09:20 execution run.
7. **Migrations**: Alembic.
8. **news-signals**: `RedisAlertPublisher` now also `XADD`s to `news:trading_signals:stream`.
9. **Charges** (added 2026-12-13): every filled order (entry and exit) gets an `order_charges` row with brokerage,
   STT, exchange, SEBI, stamp duty, GST, DP charge and total. The figures come from Kite's contract-note calculator
   (`POST /margins/charges` on kite-connect-analysis). When Kite can't answer, the configured rate card is used
   (status `ESTIMATED`): at once for paper trades, and for live orders after `CHARGES_KITE_MAX_ATTEMPTS` tries.
   Positions get `charges_total` and `net_pnl`. `daily_summaries` keeps one row per day and mode (LIVE/PAPER): orders
   executed (buy/sell), failed entries, turnover, the charge breakdown, positions opened/closed, gross and net P&L.
   It is never archived. Charges recorded today count toward the daily loss limit.
10. **Decision journal** (added 2026-12-15): `trade_journal` stores one permanent row per final evaluation of a stock.
    It covers the stage and outcome, the reason, an explanation, and every check with its value and threshold. All
    risk rules are evaluated, not only up to the first failure. It also holds the proposed trade, key market factors
    and each model's vote (`journal_votes`). After the close the day's candles are replayed to score each decision
    (moves after 15/60 minutes and at the close, a target-or-stop-first shadow trade, a verdict) and each vote.
    `/api/v1/analysis/{journal,summary,models}` report on it.
11. **Exit journal** (added 2026-12-15): `exit_journal` stores one permanent row per review of an open position.
    That covers AI hold/tighten/exit, hard-rule exits, manual closes and holds caused by missing data. Each row has
    the trigger, action, reason, explanation, the position at that moment, every hard-exit rule and AI check, and
    each model's vote (`exit_journal_votes`). After the close it is scored with moves in the position's favour:
    GOOD_EXIT / EARLY_EXIT, GOOD_HOLD / BAD_HOLD, PROTECTED / STOPPED_EARLY. Reported by `/api/v1/analysis/exits*`
    and `/api/v1/analysis/models?decision=exit`.

The implementation and its run instructions are in `README.md`.
