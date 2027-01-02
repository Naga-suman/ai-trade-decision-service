"""Notifications: stored in the DB, then sent to every channel.

Channels are pluggable. EmailChannel is a placeholder: wire SMTP / a mail API
into `send` later and set EMAIL_NOTIFICATIONS_ENABLED=true.
"""

from __future__ import annotations

import logging
from typing import Any, Protocol

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.activity import log_event
from app.models import Notification

log = logging.getLogger(__name__)


class NotificationKind:
    INSUFFICIENT_FUNDS = "INSUFFICIENT_FUNDS"
    ORDER_FAILED = "ORDER_FAILED"
    ORDER_OUTCOME_UNKNOWN = "ORDER_OUTCOME_UNKNOWN"
    EXIT_FAILED = "EXIT_FAILED"
    STOP_ORDER_FAILED = "STOP_ORDER_FAILED"
    DATA_UNAVAILABLE = "DATA_UNAVAILABLE"
    NO_AI_VOTERS = "NO_AI_VOTERS"
    CLOSED_EXTERNALLY = "CLOSED_EXTERNALLY"
    POSITION_OPENED = "POSITION_OPENED"
    POSITION_CLOSED = "POSITION_CLOSED"


class Channel(Protocol):
    name: str

    async def send(self, n: Notification) -> bool: ...


class LogChannel:
    name = "log"

    async def send(self, n: Notification) -> bool:
        level = {"CRITICAL": logging.CRITICAL, "WARNING": logging.WARNING}.get(n.severity, logging.INFO)
        log.log(level, "NOTIFY [%s] %s: %s", n.kind, n.title, n.message)
        return True


class EmailChannel:
    """Placeholder until email delivery is added."""

    name = "email"

    def __init__(self, enabled: bool, to: str) -> None:
        self.enabled = enabled and bool(to)
        self.to = to

    async def send(self, n: Notification) -> bool:
        if not self.enabled:
            return False
        # TODO: send via SMTP or a mail API (subject = n.title, body = n.message) to self.to
        log.info("email channel not implemented yet; would email %s: %s", self.to, n.title)
        return False


class Notifier:
    def __init__(self, sessionmaker: async_sessionmaker[AsyncSession], channels: list[Channel]) -> None:
        self.sessionmaker = sessionmaker
        self.channels = channels

    async def notify(
        self,
        kind: str,
        title: str,
        message: str,
        *,
        severity: str = "WARNING",
        payload: dict[str, Any] | None = None,
        dedupe_key: str | None = None,
    ) -> Notification | None:
        """Store and send. With `dedupe_key`, a second notification with the same key is dropped."""
        try:
            async with self.sessionmaker() as s, s.begin():
                if dedupe_key and await s.scalar(select(Notification.id).where(Notification.dedupe_key == dedupe_key)):
                    return None
                n = Notification(
                    kind=kind,
                    severity=severity,
                    title=title,
                    message=message,
                    payload=payload,
                    dedupe_key=dedupe_key,
                    channels_sent=[],
                )
                s.add(n)
        except IntegrityError:  # raced with an identical notification
            return None
        except Exception:
            log.exception("could not store notification %s: %s", kind, title)
            n = Notification(kind=kind, severity=severity, title=title, message=message, payload=payload)
        log_event("notification", status=severity, message=title, kind=kind, detail=message)
        sent: list[str] = []
        for ch in self.channels:
            try:
                if await ch.send(n):
                    sent.append(ch.name)
            except Exception:
                log.exception("notification channel %s failed", ch.name)
        if n.id is not None and sent:
            async with self.sessionmaker() as s, s.begin():
                row = await s.get(Notification, n.id)
                if row:
                    row.channels_sent = sent
        return n
