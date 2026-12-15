"""Background jobs (all times Asia/Kolkata).

| job          | when                                         |
|--------------|----------------------------------------------|
| exits        | every 3 min (runs only while market is open) |
| pre_open     | 09:00 Mon-Fri (skips holidays itself)        |
| backfill     | every 15 min + at startup                    |
| ai_models    | every AI_MODEL_REFRESH_HOURS                 |
| charges      | every CHARGES_CHECK_INTERVAL_MINUTES + 15:45 |
| journal      | hourly + 15:50 (scores the day's decisions)  |
| archive      | daily at ARCHIVE_HOUR:00                     |

The entry dispatcher is not here: it is a long-running loop woken by new alerts
(see EntryEvaluator.run_forever), and the 09:20 deferred run happens naturally
because deferred tickers become eligible at that time.
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta

from apscheduler.schedulers.asyncio import AsyncIOScheduler

from app.container import Container

log = logging.getLogger(__name__)


async def _safe(name: str, coro_fn) -> None:
    try:
        result = await coro_fn()
        log.debug("job %s: %s", name, result)
    except Exception:
        log.exception("job %s failed", name)


def build_scheduler(c: Container) -> AsyncIOScheduler:
    s = c.settings
    sched = AsyncIOScheduler(timezone=s.timezone)
    common = {"max_instances": 1, "coalesce": True, "misfire_grace_time": 120}
    sched.add_job(_safe, "interval", args=["exits", c.exits.run], minutes=s.exit_check_interval_minutes, id="exits", **common)
    sched.add_job(
        _safe,
        "cron",
        args=["pre_open", c.pre_open.run],
        day_of_week="mon-fri",
        hour=s.pre_open_run_time.hour,
        minute=s.pre_open_run_time.minute,
        id="pre_open",
        **common,
    )
    if s.backfill_enabled:
        sched.add_job(
            _safe,
            "interval",
            args=["backfill", c.backfill.run],
            minutes=s.backfill_interval_minutes,
            next_run_time=datetime.now(UTC) + timedelta(seconds=20),
            id="backfill",
            **common,
        )
    sched.add_job(
        _safe,
        "interval",
        args=["ai_models", c.panel.refresh_models],
        hours=s.ai_model_refresh_hours,
        id="ai_models",
        **common,
    )
    sched.add_job(
        _safe,
        "interval",
        args=["charges", c.charges.run],
        minutes=s.charges_check_interval_minutes,
        id="charges",
        **common,
    )
    # after the close, so the day's summary is final even if the interval job just missed the last exits
    sched.add_job(
        _safe, "cron", args=["charges", c.charges.run], day_of_week="mon-fri", hour=15, minute=45, id="charges_eod", **common
    )
    # scores each journaled decision against the day's candles once the market has closed
    sched.add_job(_safe, "interval", args=["journal", c.journal.run], hours=1, id="journal", **common)
    sched.add_job(
        _safe, "cron", args=["journal", c.journal.run], day_of_week="mon-fri", hour=15, minute=50, id="journal_eod", **common
    )
    sched.add_job(_safe, "cron", args=["archive", c.archiver.run], hour=s.archive_hour, minute=0, id="archive", **common)
    return sched
