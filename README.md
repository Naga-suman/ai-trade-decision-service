# ai-trade-decision-service

Turns `news-signals` alerts into trades. Every alert is stored and given a status. For each stock in an alert,
the service:

1. gets the analysis from `analysis-service` and the quote from `kite-connect-analysis`, all calls **in parallel**;
2. asks every configured AI model (Claude, OpenRouter, Groq, Gemini, …) **in parallel**;
3. combines their answers by majority vote;
4. applies hard risk and money rules, including that the analysis must agree with the trade;
5. places the order through `kite-connect-analysis`.

Every 3 minutes it re-checks the positions it opened and decides whether to close them.

It never talks to Zerodha directly. Start with `DRY_RUN=true` (the default): everything runs, including positions
and exits, but on paper.

It also records why every trade was taken or skipped, and why every open position was held, tightened or closed.
After each close it checks those decisions against what the price actually did, so you can measure how good the AI
models and the rules are (see [Decision journal](#decision-journal-model-analysis)).

## Related services

| service | role |
|---|---|
| [news-signals](https://github.com/Naga-suman/news-signals) | collects and scores news; publishes each alert to the Redis stream `news:trading_signals:stream` |
| [kite-connect-analysis](https://github.com/Naga-suman/kite-connect-analysis) | Zerodha Kite gateway: quotes, funds, orders, charges |
| analysis-service | all technical analysis: indicators, patterns, trend signals, levels, market breadth |
| logging-service | keeps what happened each day (`app/activity.py` sends it) for the UI's Activity page |
| ai-trade-decision-service (this repo) | decides, places and manages trades; keeps the journal and daily reports |

Stack: Python 3.12, FastAPI, async SQLAlchemy 2 + Alembic (PostgreSQL), Redis Streams, APScheduler (Asia/Kolkata),
httpx.

## Flow

```
news-signals --XADD--> Redis Stream --consumer group--> store alert (status per stock) --ACK
                                    (+ REST backfill every 15 min for anything missed)
   in entry window (09:15-14:45 trading day) -> PENDING, evaluated now
   otherwise (night / weekend / holiday / late) -> DEFERRED until 09:20 next session
        09:00 pre-open: AI reads overnight news against daily charts (no orders)
        09:20: full re-analysis with fresh 15-min indicators, then trade
evaluate (grouped per stock): quote + analysis (parallel, required) -> AI votes -> consensus -> product -> risk & money -> order
every 3 min: reconcile with broker -> hard exits (SL / target / 15:15 / time) -> AI HOLD / EXIT / TIGHTEN_SL
every 5 min + 15:45: charges for each filled order -> position net P&L -> daily summary
every evaluation -> trade_journal, every exit review -> exit_journal (why);
   15:50: replay the day's candles -> verdict per decision and per model vote
daily 02:00: rows older than 7 days move to *_archive tables (daily summaries stay)
```

### Background jobs (IST)

| job | when | what |
|---|---|---|
| dispatcher | continuous, woken by each new alert | evaluates waiting stocks inside the entry window |
| `exits` | every 3 min while the market is open | reconciles with the broker and reviews every open position |
| `pre_open` | 09:00 Mon-Fri | AI reads the overnight news for deferred stocks (no orders) |
| `backfill` | every 15 min + at start-up | pulls any alert the stream missed from news-signals' REST API |
| `charges` | every 5 min + 15:45 | charges for filled orders, net P&L, daily summaries |
| `journal` | hourly + 15:50 | scores the day's entry and exit decisions against the candles |
| `ai_models` | every `AI_MODEL_REFRESH_HOURS` | refreshes the list of available models |
| `archive` | daily at `ARCHIVE_HOUR` (02:00) + 2 minutes after start-up | moves rows older than `RETENTION_DAYS` to the archive tables |

Run any job now with `POST /api/v1/jobs/{name}/run`.

## Analysis (analysis-service)

`app/gateways/analysis.py` sends every call for a stock at the same time, together with the quote:

| call | endpoint | needed for an entry |
|---|---|---|
| `scan_15m` | `GET /analysis/scan-by-symbol` | yes |
| `signals_15m` (Murphy checklist, SuperTrend, Keltner, ...) | `POST /analyze` | yes |
| `scan_day`, `signals_day` | the same two, on daily candles | no (but without daily signals a DELIVERY trade is rejected) |
| `levels_5m` (pivots, market profile) | `POST /analyze` | no |
| `relative_strength` against NIFTY 50 | `POST /intermarket` | no |
| `futures` open interest, F&O stocks only | `POST /futures/summary` | no |
| `market` (Dow Theory, breadth of the NIFTY 50) | `POST /dow/confirm`, `POST /breadth` | no; shared by all stocks for 5 minutes |

- A needed call that fails stops the evaluation at once; the stock is retried in 3 minutes (`DATA_UNAVAILABLE`).
  Other calls that fail or are slow are left out and listed under `analysis.unavailable`.
- Analysis whose last 15-minute candle is older than `ANALYSIS_MAX_AGE_MINUTES` is refused.
- `app/indicators/digest.py` shrinks the answers to a short summary. It goes into the AI prompt, the decision's
  `market_context` and the journal.
- **It can block a trade:** at least `MIN_ANALYSIS_AGREEMENT` (0.5) of the directional signals must point the
  trade's way, on 15-minute candles for INTRADAY and daily candles for DELIVERY. Otherwise the stock is
  `REJECTED_RISK` / `ANALYSIS_DISAGREES`. The analysis never starts a trade by itself: the AI vote is still needed.
- Exit checks wait at most `ANALYSIS_EXIT_TIMEOUT_SECONDS`; stop loss and target work without analysis.

## Alert statuses

Each stock in an alert has its own status (`alert_tickers.status`):

| status | meaning |
|---|---|
| `PENDING` | waiting to be evaluated now |
| `DEFERRED` | arrived while new entries were closed; evaluated at the next 09:20 run |
| `EVALUATING` | being processed |
| `IGNORED` | `LOW_URGENCY` / `DUPLICATE_CLUSTER` (same story already decided) |
| `NO_TRADE` | the AI panel had no majority, low confidence, or vetoed the news |
| `REJECTED_RISK` | `KILL_SWITCH`, `NO_PRODUCT_ENABLED`, `ALREADY_IN_POSITION`, `INSUFFICIENT_FUNDS`, `MAX_OPEN_POSITIONS`, `DAILY_LOSS_LIMIT`, `REWARD_RISK_TOO_LOW`, `STOP_LOSS_*`, `ANALYSIS_DISAGREES`, `AGAINST_MARKET`, `TOO_FEW_SHARES_TRADED`, `SPREAD_TOO_WIDE`, `STOPPED_OUT_TODAY`, … |
| `DATA_UNAVAILABLE` | indicators, quote, funds or AI were unavailable. Retried every 3 min, up to 5 times, then final with a notification |
| `DRY_RUN` | a paper position was opened |
| `ORDER_PLACED` / `ORDER_FAILED` | real order sent, or rejected |

The alert row summarises its stocks: `status` (`RECEIVED`/`DEFERRED`/`PROCESSING`/`COMPLETED`), `order_placed`,
and `outcome_summary` (for example `INFY: ORDER_PLACED, TCS: NO_TRADE (NO_MAJORITY)`).

## Money rule

**Stop orders:** each live position also has a stop-loss (SL-M) order at Zerodha, tag `aits<position id>`, so it
stays protected while this service or the Kite login is down. It is a day order: a delivery position gets a new
one at the first check after the daily login, and is unprotected until then. Switch: `BROKER_STOP_ORDERS`.

Each trade may use at most `CAPITAL_USAGE_PCT` (10%) of the funds available at the moment it is placed. For
example, with Rs 1,00,000 free a trade gets up to Rs 10,000; the next one gets 10% of what is left.
`MAX_OPEN_POSITIONS` (10) separately caps how many trades are open at once. The service calculates the
quantity; the AI never does.

- When the available funds can't buy even one share, the trade is rejected with `INSUFFICIENT_FUNDS` and an
  `INSUFFICIENT_FUNDS` notification is raised (once per day).
- A stock priced above 10% of the funds is rejected with `PRICE_ABOVE_TRADE_BUDGET`, without a notification.
- New entries stop for the day once the day's P&L reaches -`MAX_DAILY_LOSS_PCT` (2%) of the account.

## Charges and daily report

Every filled order (a position's entry, and its exit) gets one `order_charges` row: brokerage, STT, exchange
charge, SEBI fee, stamp duty, GST, DP charge, total, plus the order id, side, quantity, price and turnover.

- **Source**: Kite's contract-note calculator, via `POST /margins/charges` on kite-connect-analysis. These are
  the exact figures (status `CALCULATED`).
- **Fallback**: when Kite can't answer, the rate card in `.env` (`CHARGE_*`, Zerodha NSE equity defaults) is used
  and the row is marked `ESTIMATED`. Paper trades fall back at once; live orders stay `PENDING` and are retried
  every run, falling back after `CHARGES_KITE_MAX_ATTEMPTS` (5) failures, so a day never has missing totals.
- **DP charge** (`DP_CHARGE_PER_SCRIP`, Rs 15.34): Kite's note leaves it out, so it is added to a delivery sell
  once per scrip per day, but not when the shares were bought the same day.
- **Positions** get `charges_total` and `net_pnl` (= gross `realized_pnl` - charges, once both legs are known).
- **Daily loss limit** counts the charges already recorded today.

`daily_summaries` holds one row per IST day and mode (`LIVE` / `PAPER`):

| column | meaning |
|---|---|
| `orders_executed`, `buy_orders`, `sell_orders` | filled orders that day (each entry and each exit is one) |
| `orders_failed` | entries rejected or cancelled by the broker |
| `turnover` | sum of quantity x price |
| `brokerage`, `stt`, `exchange_txn_charge`, `sebi_charge`, `stamp_duty`, `gst`, `dp_charge`, `total_charges` | charges paid that day |
| `charges_pending`, `charges_estimated` | how many orders are still waiting for Kite / used the rate card |
| `positions_opened`, `positions_closed`, `winners`, `losers` | trades that day |
| `gross_pnl`, `net_pnl` | P&L of positions closed that day; net = gross - all charges paid that day |

Net P&L per day is cash-basis: a delivery trade's buy charges count on the buy day. The summary is rebuilt by the
charges job (every `CHARGES_CHECK_INTERVAL_MINUTES` and at 15:45). It is never archived, and rebuilding an old
day reads the archive tables too.

## Decision journal (model analysis)

Every final evaluation of a stock writes one `trade_journal` row, whether it traded or not. It is never archived.

- **Where it ended:**
  - `stage`: GATE, FILTER, POSITION, DATA, AI, PRODUCT, RISK or EXECUTION.
  - `outcome`: PLACED, REJECTED, NO_TRADE, IGNORED, FAILED, or RETRY (the AI was unavailable and it will be
    retried).
  - `reason_code` and a plain-English `explanation`. For example: "REJECTED at RISK: REWARD_RISK_TOO_LOW.
    REWARD_RISK_TOO_LOW was 0.83, needed >= 1.5. AI: 3/3 valid, BUY 3 ...".
- **Every check** in `checks`, each as `{rule, passed, value, required}`. These cover the AI checks (valid votes,
  news-valid veto, majority, confidence), the product choice and *all* risk rules. Rules after the failing one are
  still evaluated, so you can see whether a trade would have failed other rules too.
- **The proposed trade:**
  - The side is the consensus side. When there was no majority, it is the side most models voted for, with their
    median levels.
  - Also stored: product, ltp, stop loss, target, reward:risk, stop distance in ATRs, quantity and capital.
- **Market factors:**
  - Flattened, for grouping: RSI, ATR %, distance from VWAP, day change and relative volume.
  - Full detail in `factors`: indicators, patterns, trading flags, budget and consensus.
- **Each model's answer** in `journal_votes`: action, confidence, levels, reasoning, error, latency, and whether it
  agreed with the panel.

After the close (15:50, retried hourly), the day's candles (`JOURNAL_OUTCOME_INTERVAL`, default 5-minute) are
replayed from the decision time:

- **Moves:** after 15 and 60 minutes, at the close, and the best and worst move. They are measured on the decision
  day only, also for delivery trades.
- **Shadow trade:** for the proposed side and levels, it checks whether the target or the stop loss was hit first.
  When both are inside one candle, it counts as stop first.
- **Verdict:**
  - Placed trades: `GOOD_TRADE` / `BAD_TRADE`, from the real net P&L once the position closes.
  - Proposed but not placed: `MISSED_PROFIT` (the target came first), `SAVED_LOSS` (the stop loss came first) or
    `NEUTRAL`.
  - Nothing proposed: `MISSED_MOVE` (the 60-minute move was at least `JOURNAL_BIG_MOVE_PCT`, 1%) or
    `CORRECT_SKIP`.
- **Each vote** is marked correct or wrong:
  - BUY/SELL: by the direction of the 60-minute move. Moves under `JOURNAL_FLAT_MOVE_PCT` (0.3%) aren't judged.
  - NO_TRADE: right if the stock didn't make a big move.

The reports:

- `GET /api/v1/analysis/summary`:
  - Counts by outcome, and every stage/reason with its verdicts. For example: how many `REWARD_RISK_TOO_LOW`
    rejections were saved losses vs missed profits.
  - Win rate and net P&L of placed trades.
  - `rejection_right_pct` and `skip_right_pct`.
  - Confidence calibration: hit rate per confidence band, which shows whether higher AI confidence really means
    better trades.
- `GET /api/v1/analysis/models` gives, per model:
  - Reliability: valid %, error % and latency.
  - Its calls and average confidence, and how often it agreed with the panel.
  - Accuracy overall and at high confidence.
  - `small_sample` stays true until 30 of its calls have been judged.

### Exit journal

Every review of an open position writes one `exit_journal` row. That covers each 3-minute check, each hard-rule
exit and each manual close. It is never archived.

- **Trigger** (`RULE`, `AI`, `MANUAL`, or `DATA` when indicators or the quote were missing), **action** (`EXIT`,
  `HOLD`, `TIGHTEN_SL`) and **reason**: `STOP_LOSS`, `TARGET`, `SQUARE_OFF`, `TIME_LIMIT`, `AI_EXIT`, `AI_TIGHTEN`,
  `NO_MAJORITY_FOR_CHANGE`, `TIGHTEN_NOT_TIGHTER`, `INDICATORS_UNAVAILABLE` and so on, with an explanation.
- **The position at that moment:** entry, price, P&L % in the position's favour, stop loss (and the new one when
  tightened), target, minutes held and the AI's planned horizon.
- **Every check:** each hard-exit rule with its value and limit (stop loss, target, 15:15 square-off, time limit),
  plus the AI checks (valid votes, exit majority, tighten majority, whether the new stop really is tighter). The
  hard exit taken is the first rule that fails, so the journal and the action always match.
- **Market factors,** the entry thesis, and each model's vote in `exit_journal_votes`.

After the close, the moves are measured *in the position's favour* (positive = good for the position):

| action | verdict |
|---|---|
| `EXIT` | `GOOD_EXIT` if the price then moved against the position by at least `JOURNAL_FLAT_MOVE_PCT` within 60 min, `EARLY_EXIT` if it kept going its way |
| `HOLD` | `GOOD_HOLD` / `BAD_HOLD` the same way |
| `TIGHTEN_SL` | `PROTECTED` if the new stop was hit and the price closed beyond it, `STOPPED_EARLY` if the price recovered past it, `NEUTRAL` if it was never hit |

Votes are scored the same way: an EXIT vote is right if the price then went against the position, a HOLD vote is
right if it went the position's way, and a TIGHTEN_SL vote is right when the result was `PROTECTED`.

The reports:

- `GET /api/v1/analysis/exits/summary` breaks the verdicts down by trigger and reason, and shows how often each
  kind of exit was right: AI exits, rule exits, AI holds and tightens. For example, a high `EARLY_EXIT` share on
  `STOP_LOSS` exits means the stops are too tight.
- `GET /api/v1/analysis/models?decision=exit` shows each model's accuracy on hold/exit calls.

There is one row per open position every 3 minutes, so with 10 positions open all day that is about 1,250 rows,
plus their votes.

## Notifications

Raised for: money running out (`INSUFFICIENT_FUNDS`), orders rejected or with an unknown outcome, exits that
failed, positions closed outside the service, positions opened and closed, data given up on after retries, and no
AI model being available. They are stored in the DB (`GET /api/v1/notifications`) and logged. The email channel
(`app/services/notifications.py::EmailChannel`) is a placeholder until email is wired in.

## Database tables

| table | kept | contents |
|---|---|---|
| `alerts`, `alert_tickers` | 7 days, then `*_archive` | every alert and the status of each stock in it |
| `decisions`, `provider_responses` | 7 days, then `*_archive` | entry / pre-open / exit decisions and every model's raw answer |
| `positions`, `order_charges` | 7 days after closing, then `*_archive` | trades and the charges of each order |
| `notifications` | 7 days, then `*_archive` | alerts raised to you |
| `daily_summaries` | forever | per-day orders, charges and P&L (LIVE / PAPER) |
| `trade_journal`, `journal_votes` | forever | why each stock was traded or not, and how it turned out |
| `exit_journal`, `exit_journal_votes` | forever | why each position was held / tightened / closed, and how it turned out |
| `runtime_settings`, `consumer_state` | forever | trading flags, stream / backfill positions |

Archive tables have the same columns plus `archived_at`, so old data stays queryable.

## Intraday / delivery

`PUT /api/v1/settings/trading` with `{"intraday_enabled": true, "delivery_enabled": true}`:

- only one product enabled: that product is used.
- both enabled: the AI panel picks per trade (majority of the agreeing voters, tie = intraday).
- SELL is always intraday, because delivery can't be shorted.
- `trading_enabled: false` is the kill switch. It stops new entries; exits keep running.

## AI models

Each provider with a key is used. `*_MODELS=auto` uses every model the account can call, filtered by regex and
capped by `*_MAX_MODELS`. You can also list exact ids. **Every model is one voter.** A trade needs a strict
majority of valid votes (2 of 3 passes) with mean confidence ≥ 0.65. A model that errors, times out or returns
bad JSON abstains. A rate-limited model cools down. The voter list is at `GET /api/v1/ai/voters`.

To add a provider:

- **OpenAI-compatible API:** no code; add it to `AI_EXTRA_PROVIDERS` in `.env`.
- **New API style:** one class implementing `LLMProvider` (`app/ai/base.py`), registered in
  `app/ai/registry.py::PROVIDER_KINDS`.

Prompts are versioned files in `app/prompts/` (`PROMPT_VERSION`). Every decision stores each model's raw answer,
so the providers can be compared later.

## Run

```powershell
python -m venv .venv
.venv\Scripts\python -m pip install -r requirements-dev.txt
# settings come from the shared ..\.env: AI keys, DATABASE_URL, KITE_API_URL, ANALYSIS_API_URL, NEWS_API_URL
.venv\Scripts\uvicorn app.main:app --port 8090
```

- Migrations (Alembic) run at startup (`MIGRATE_ON_START`). To run them by hand:
  `.venv\Scripts\python -m alembic upgrade head`.
- Tables live in the schema `ai_decisions` of the shared `DATABASE_URL`; the first migration run creates it.
- `news-signals` must run with `ALERT_STREAM=news:trading_signals:stream`, which is now the default.
- Update `config/nse_holidays.yaml` every year. `/health` warns when the current year has no holidays listed.
- Run a single instance. Jobs are guarded by Postgres advisory locks, but `CONSUMER_NAME` must be unique per instance.
- Never commit `.env`: it holds the AI keys and the database password (`.gitignore` excludes it).

Docker (one process: the API, the stream consumer and the scheduler run together):

```powershell
docker build -t ai-trade-decision-service .
docker run --env-file ..\.env -p 8090:8090 ai-trade-decision-service
```

## Project layout

```
app/
  main.py, container.py, scheduler.py   app start-up, wiring, background jobs
  config.py                             all settings (see .env.example)
  models.py, db.py                      tables (+ archive twins), sessions
  market_calendar.py                    NSE sessions, holidays, deferred-run timing
  ai/                                   providers (Claude, OpenAI-compatible, Gemini), panel, consensus, prompts
  prompts/                              versioned prompt files (entry / exit / pre-open)
  gateways/                             kite-connect-analysis, analysis-service and news-signals clients
  indicators/snapshot.py, digest.py     market snapshot and analysis summary given to the AI
  risk/rules.py                         hard risk and money rules
  services/                             intake, listener, backfill, evaluator, execution, exits,
                                        pre_open, charges, journal, archive, notifications
  api/routes.py                         admin / reporting API
migrations/versions/                    Alembic migrations (0001-0004)
config/nse_holidays.yaml                NSE trading holidays (update yearly)
tests/                                  pytest suite (SQLite + fakes)
SPEC.md                                 the design spec and the decisions taken
```

## API (`X-API-Key: $SERVICE_API_KEY` when set)

| | |
|---|---|
| `GET /health` | DB, Redis, stream backlog, kite and analysis-service reachability, AI voters, warnings |
| `GET/PUT /api/v1/settings/trading` | intraday / delivery / kill-switch flags |
| `GET /api/v1/alerts?status=&order_placed=&symbol=&day=` | alerts with per-stock status |
| `GET /api/v1/alerts/{id}` | alert, decisions, and every model's answer |
| `POST /api/v1/alerts/{id}/reprocess` | queue an alert again (stocks that already traded are skipped) |
| `POST /api/v1/evaluate` | inject a `news_signal` payload (testing) |
| `GET /api/v1/positions?status=OPEN\|ACTIVE\|CLOSED` · `POST /api/v1/positions/{id}/close` | positions / manual exit |
| `GET /api/v1/positions/{id}` | one position (also archived) with its entry and exit charges |
| `GET /api/v1/reports/daily?from_date=&to_date=&mode=LIVE\|PAPER` | per-day orders, charges, P&L, and range totals |
| `GET /api/v1/reports/daily/{YYYY-MM-DD}?mode=` | that day's summary and every order with its charges |
| `POST /api/v1/reports/daily/rebuild?from_date=&to_date=` | fetch pending charges now and recompute summaries |
| `GET /api/v1/analysis/journal?from_date=&to_date=&symbol=&outcome=&stage=&reason=&verdict=&mode=` | every evaluation with its checks, explanation and verdict |
| `GET /api/v1/analysis/journal/{id}` | one evaluation with every model's answer |
| `GET /api/v1/analysis/summary?from_date=&to_date=&mode=` | outcomes, rejection reasons vs hindsight, win rate, confidence calibration |
| `GET /api/v1/analysis/models?decision=entry\|exit&from_date=&to_date=&mode=&min_confidence=` | per-model reliability and accuracy |
| `GET /api/v1/analysis/exits?position_id=&symbol=&action=&trigger=&reason=&verdict=&mode=` | every hold / tighten / exit review with checks and verdict |
| `GET /api/v1/analysis/exits/{id}` | one review with every model's answer |
| `GET /api/v1/analysis/exits/summary?from_date=&to_date=&mode=` | how exits, holds and tightens turned out, per trigger and reason |
| `GET /api/v1/notifications` · `POST /api/v1/notifications/{id}/read` | notifications |
| `GET /api/v1/ai/voters?refresh=true` | current models and cool-downs |
| `POST /api/v1/jobs/{dispatch\|exits\|pre_open\|backfill\|charges\|journal\|archive}/run` | run a job now |

## Tests

```powershell
.venv\Scripts\python -m pytest -q        # SQLite + fakes: no Postgres, Redis, Kite or AI keys needed
.venv\Scripts\python -m ruff check app tests migrations
```
