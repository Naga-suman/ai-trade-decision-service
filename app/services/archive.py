"""Daily archive: move rows older than RETENTION_DAYS into the *_archive twin tables.

Rows are copied and deleted in the same transaction, in batches, so a crash can
never lose or duplicate a row. Work still in flight is never moved: alerts that
are not COMPLETED, anything tied to a position that is still active, and the
decisions those rows point to. A position moves together with its order_charges
rows, and not while any of its charges are still pending. The daily_summaries
table is never archived.
"""

from __future__ import annotations

import logging
from datetime import timedelta
from typing import Any

import redis.asyncio as aioredis
from sqlalchemy import delete, insert, select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.config import Settings
from app.market_calendar import Clock
from app.models import (
    Alert,
    AlertArchive,
    AlertStatus,
    AlertTicker,
    AlertTickerArchive,
    ChargeStatus,
    Decision,
    DecisionArchive,
    Notification,
    NotificationArchive,
    OrderCharge,
    OrderChargeArchive,
    Position,
    PositionArchive,
    PositionStatus,
    ProviderResponse,
    ProviderResponseArchive,
)
from app.services.locks import job_lock

log = logging.getLogger(__name__)


def _columns(model) -> list[str]:
    return [c.name for c in model.__table__.columns]


class Archiver:
    def __init__(
        self,
        settings: Settings,
        engine: AsyncEngine,
        sessionmaker: async_sessionmaker[AsyncSession],
        clock: Clock,
        redis: aioredis.Redis | None = None,
    ) -> None:
        self.s = settings
        self.engine = engine
        self.sessionmaker = sessionmaker
        self.clock = clock
        self.redis = redis

    async def run(self) -> dict[str, int]:
        async with job_lock(self.engine, "archive") as got:
            if not got:
                return {"skipped_locked": 1}
            cutoff = self.clock.now() - timedelta(days=self.s.retention_days)
            stats: dict[str, int] = {}
            stats["alerts"] = await self._archive_alerts(cutoff)
            stats["decisions"] = await self._archive_decisions(cutoff)
            stats["positions"] = await self._archive_positions(cutoff)
            stats["notifications"] = await self._move_where(Notification, NotificationArchive, [Notification.created_at < cutoff])
            stats["stream_trimmed"] = await self._trim_stream(cutoff)
            log.info("archive (older than %s): %s", cutoff.isoformat(), stats)
            return stats

    async def _active_position_ids(self, s: AsyncSession) -> set[int]:
        return set((await s.execute(select(Position.id).where(Position.status.in_(PositionStatus.ACTIVE)))).scalars())

    async def _archive_alerts(self, cutoff) -> int:
        moved = 0
        while True:
            async with self.sessionmaker() as s, s.begin():
                tied_to_active = (
                    select(AlertTicker.alert_id)
                    .join(Position, Position.id == AlertTicker.position_id)
                    .where(Position.status.in_(PositionStatus.ACTIVE))
                )
                ids = list(
                    (
                        await s.execute(
                            select(Alert.id)
                            .where(
                                Alert.status == AlertStatus.COMPLETED,
                                Alert.received_at < cutoff,
                                Alert.id.not_in(tied_to_active),
                            )
                            .order_by(Alert.id)
                            .limit(self.s.archive_batch_size)
                        )
                    ).scalars()
                )
                if not ids:
                    return moved
                ticker_ids = list((await s.execute(select(AlertTicker.id).where(AlertTicker.alert_id.in_(ids)))).scalars())
                await self._copy_delete(s, AlertTicker, AlertTickerArchive, ticker_ids)
                await self._copy_delete(s, Alert, AlertArchive, ids)
                moved += len(ids)
                if len(ids) < self.s.archive_batch_size:
                    return moved

    async def _archive_decisions(self, cutoff) -> int:
        moved = 0
        while True:
            async with self.sessionmaker() as s, s.begin():
                active = await self._active_position_ids(s)
                still_referenced = select(AlertTicker.decision_id).where(AlertTicker.decision_id.is_not(None))
                active_entry = select(Position.entry_decision_id).where(
                    Position.status.in_(PositionStatus.ACTIVE), Position.entry_decision_id.is_not(None)
                )
                q = (
                    select(Decision.id)
                    .where(
                        Decision.created_at < cutoff,
                        Decision.id.not_in(still_referenced),
                        Decision.id.not_in(active_entry),
                    )
                    .order_by(Decision.id)
                    .limit(self.s.archive_batch_size)
                )
                if active:
                    q = q.where((Decision.position_id.is_(None)) | (Decision.position_id.not_in(active)))
                ids = list((await s.execute(q)).scalars())
                if not ids:
                    return moved
                resp_ids = list(
                    (await s.execute(select(ProviderResponse.id).where(ProviderResponse.decision_id.in_(ids)))).scalars()
                )
                await self._copy_delete(s, ProviderResponse, ProviderResponseArchive, resp_ids)
                await self._copy_delete(s, Decision, DecisionArchive, ids)
                moved += len(ids)
                if len(ids) < self.s.archive_batch_size:
                    return moved

    async def _archive_positions(self, cutoff) -> int:
        moved = 0
        pending = select(OrderCharge.position_id).where(OrderCharge.status == ChargeStatus.PENDING)
        while True:
            async with self.sessionmaker() as s, s.begin():
                ids = list(
                    (
                        await s.execute(
                            select(Position.id)
                            .where(
                                Position.status.in_(PositionStatus.DONE),
                                Position.closed_at < cutoff,
                                Position.id.not_in(pending),
                            )
                            .order_by(Position.id)
                            .limit(self.s.archive_batch_size)
                        )
                    ).scalars()
                )
                if not ids:
                    return moved
                charge_ids = list((await s.execute(select(OrderCharge.id).where(OrderCharge.position_id.in_(ids)))).scalars())
                await self._copy_delete(s, OrderCharge, OrderChargeArchive, charge_ids)
                await self._copy_delete(s, Position, PositionArchive, ids)
                moved += len(ids)
                if len(ids) < self.s.archive_batch_size:
                    return moved

    async def _move_where(self, model, archive, conditions: list[Any]) -> int:
        moved = 0
        while True:
            async with self.sessionmaker() as s, s.begin():
                ids = list(
                    (
                        await s.execute(select(model.id).where(*conditions).order_by(model.id).limit(self.s.archive_batch_size))
                    ).scalars()
                )
                if not ids:
                    return moved
                await self._copy_delete(s, model, archive, ids)
                moved += len(ids)
                if len(ids) < self.s.archive_batch_size:
                    return moved

    async def _copy_delete(self, s: AsyncSession, model, archive, ids: list[int]) -> None:
        if not ids:
            return
        cols = _columns(model)
        src = model.__table__
        await s.execute(insert(archive.__table__).from_select(cols, select(*[src.c[c] for c in cols]).where(src.c.id.in_(ids))))
        await s.execute(delete(src).where(src.c.id.in_(ids)))

    async def _trim_stream(self, cutoff) -> int:
        if self.redis is None:
            return 0
        try:
            min_id = f"{int(cutoff.timestamp() * 1000)}-0"
            return int(await self.redis.xtrim(self.s.alert_stream, minid=min_id, approximate=True) or 0)
        except Exception as exc:  # trimming is housekeeping only
            log.warning("stream trim failed: %s", exc)
            return 0
