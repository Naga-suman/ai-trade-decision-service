"""Persist a decision together with every voter's answer (for audit and provider comparison)."""

from __future__ import annotations

from datetime import datetime
from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.activity import log_event
from app.ai.base import Vote
from app.models import Decision, ProviderResponse


async def save_decision(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    symbol: str,
    kind: str,
    prompt_version: str,
    votes: list[Vote],
    alert_ids: list[int] | None = None,
    deferred: bool = False,
    position_id: int | None = None,
    market_context: dict[str, Any] | None = None,
    consensus: dict[str, Any] | None = None,
    risk_result: dict[str, Any] | None = None,
    final_action: str | None = None,
    created_at: datetime | None = None,
) -> Decision:
    async with sessionmaker() as s, s.begin():
        d = Decision(
            symbol=symbol,
            kind=kind,
            deferred=deferred,
            position_id=position_id,
            alert_ids=alert_ids or [],
            prompt_version=prompt_version,
            market_context=market_context,
            consensus=consensus,
            risk_result=risk_result,
            final_action=final_action,
        )
        if created_at is not None:
            d.created_at = created_at
        s.add(d)
        await s.flush()
        for v in votes:
            s.add(
                ProviderResponse(
                    decision_id=d.id,
                    provider=v.voter.provider,
                    model=v.voter.model,
                    latency_ms=v.latency_ms,
                    raw_text=(v.raw_text or "")[:20000] or None,
                    parsed=v.verdict.model_dump() if v.verdict is not None else None,
                    error=v.error,
                )
            )
    log_event(
        "decision.saved",
        status=final_action,
        message=(consensus or {}).get("reason"),
        symbol=symbol,
        decision_id=d.id,
        kind=kind,
        position_id=position_id,
        alert_ids=alert_ids or [],
        consensus=consensus,
        risk_result=risk_result,
        considered=market_context,
        votes=[
            {
                "model": v.voter.key,
                "latency_ms": v.latency_ms,
                "error": v.error and v.error[:500],
                **(v.verdict.model_dump() if v.verdict is not None else {}),
            }
            for v in votes
        ],
    )
    return d


async def update_decision(sessionmaker: async_sessionmaker[AsyncSession], decision_id: int, **values: Any) -> None:
    async with sessionmaker() as s, s.begin():
        d = await s.get(Decision, decision_id)
        if d:
            for k, v in values.items():
                setattr(d, k, v)
            risk = values.get("risk_result") or {}
            log_event(
                "decision.updated",
                status=d.final_action,
                message=risk.get("reason"),
                symbol=d.symbol,
                decision_id=d.id,
                **values,
            )
