"""Market hours, trading days and the entry window, all in Asia/Kolkata."""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import yaml

from app.config import Settings


class Clock:
    """Injectable 'now' so schedules can be tested."""

    def __init__(self, now_fn: Callable[[], datetime] | None = None) -> None:
        self._now_fn = now_fn or (lambda: datetime.now(UTC))

    def now(self) -> datetime:
        return self._now_fn()


def load_holidays(path: Path) -> set[date]:
    if not path.exists():
        return set()
    data = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    return {date.fromisoformat(str(d)) for d in data.get("holidays") or []}


class MarketCalendar:
    def __init__(self, settings: Settings, holidays: set[date] | None = None) -> None:
        self.s = settings
        self.tz = ZoneInfo(settings.timezone)
        self.holidays = holidays if holidays is not None else load_holidays(settings.holidays_file)

    # -- basics ---------------------------------------------------------------
    def local(self, when: datetime) -> datetime:
        return when.astimezone(self.tz)

    def at(self, day: date, t: time) -> datetime:
        """A local wall-clock time on `day`, returned in UTC."""
        return datetime.combine(day, t, tzinfo=self.tz).astimezone(UTC)

    def is_trading_day(self, day: date) -> bool:
        return day.weekday() < 5 and day not in self.holidays

    def is_market_open(self, now: datetime) -> bool:
        local = self.local(now)
        return self.is_trading_day(local.date()) and self.s.market_open <= local.time() < self.s.market_close

    def in_entry_window(self, now: datetime) -> bool:
        """True while new positions may be opened."""
        local = self.local(now)
        return self.is_trading_day(local.date()) and self.s.market_open <= local.time() < self.s.no_new_entry_after

    def next_trading_day(self, after: date) -> date:
        day = after + timedelta(days=1)
        while not self.is_trading_day(day):
            day += timedelta(days=1)
        return day

    # -- scheduling -------------------------------------------------------------
    def deferred_run_at(self, now: datetime) -> datetime:
        """When an alert that arrived outside the entry window is evaluated:
        today's deferred run if it is still ahead, otherwise the next session's."""
        local = self.local(now)
        today = local.date()
        if self.is_trading_day(today) and local.time() < self.s.deferred_run_time:
            return self.at(today, self.s.deferred_run_time)
        return self.at(self.next_trading_day(today), self.s.deferred_run_time)

    def session_bounds(self, day: date) -> tuple[datetime, datetime]:
        return self.at(day, self.s.market_open), self.at(day, self.s.market_close)

    def start_of_local_day(self, now: datetime) -> datetime:
        return self.at(self.local(now).date(), time(0, 0))

    def past_square_off(self, now: datetime) -> bool:
        return self.local(now).time() >= self.s.intraday_square_off_time

    def trading_days_between(self, start: datetime, end: datetime) -> int:
        """Number of trading days after `start`'s date up to and including `end`'s date."""
        d, last, n = self.local(start).date(), self.local(end).date(), 0
        while d < last:
            d += timedelta(days=1)
            if self.is_trading_day(d):
                n += 1
        return n

    def has_holidays_for(self, year: int) -> bool:
        return any(h.year == year for h in self.holidays)
