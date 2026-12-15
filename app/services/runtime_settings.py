"""Trading flags that can be changed through the API without a restart."""

from __future__ import annotations

from dataclasses import asdict, dataclass

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.db import utcnow
from app.models import RuntimeSetting

KEY = "trading"


@dataclass
class TradingFlags:
    trading_enabled: bool = True  # kill switch for NEW entries (exits always run)
    intraday_enabled: bool = True
    delivery_enabled: bool = False

    def to_dict(self) -> dict[str, bool]:
        return asdict(self)


class RuntimeSettings:
    def __init__(self, sessionmaker: async_sessionmaker[AsyncSession]) -> None:
        self.sessionmaker = sessionmaker

    async def get(self) -> TradingFlags:
        async with self.sessionmaker() as s:
            row = await s.get(RuntimeSetting, KEY)
            stored = row.value if row and isinstance(row.value, dict) else {}
        defaults = TradingFlags().to_dict()
        return TradingFlags(**{k: bool(stored.get(k, v)) for k, v in defaults.items()})

    async def update(self, **changes: bool | None) -> TradingFlags:
        async with self.sessionmaker() as s, s.begin():
            row = (await s.execute(select(RuntimeSetting).where(RuntimeSetting.key == KEY).with_for_update())).scalar()
            current = TradingFlags().to_dict()
            if row and isinstance(row.value, dict):
                current.update({k: bool(v) for k, v in row.value.items() if k in current})
            current.update({k: bool(v) for k, v in changes.items() if v is not None and k in current})
            if row:
                row.value = current
                row.updated_at = utcnow()
            else:
                s.add(RuntimeSetting(key=KEY, value=current))
        return TradingFlags(**current)
