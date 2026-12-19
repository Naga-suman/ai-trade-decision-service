"""Builds the long-lived service objects (one set per process)."""

from __future__ import annotations

from dataclasses import dataclass

import redis.asyncio as aioredis
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.ai.consensus import ConsensusRules, MajorityEntryConsensus, MajorityExitConsensus
from app.ai.registry import AIPanel, build_providers
from app.config import Settings
from app.db import create_engine, create_sessionmaker
from app.gateways.analysis import AnalysisGateway, AnalysisServiceClient
from app.gateways.kite import BrokerGateway, KiteGateway
from app.gateways.news import NewsSignalsClient
from app.market_calendar import Clock, MarketCalendar
from app.services.archive import Archiver
from app.services.backfill import Backfiller
from app.services.charges import ChargesRecorder
from app.services.evaluator import EntryEvaluator
from app.services.execution import Executor
from app.services.exits import ExitManager
from app.services.intake import AlertIntake
from app.services.journal import JournalRecorder
from app.services.listener import StreamListener
from app.services.notifications import EmailChannel, LogChannel, Notifier
from app.services.pre_open import PreOpenPreparer
from app.services.runtime_settings import RuntimeSettings


@dataclass
class Container:
    settings: Settings
    engine: AsyncEngine
    sessionmaker: async_sessionmaker[AsyncSession]
    redis: aioredis.Redis
    clock: Clock
    calendar: MarketCalendar
    broker: BrokerGateway
    analysis: AnalysisGateway
    news: NewsSignalsClient
    panel: AIPanel
    notifier: Notifier
    runtime: RuntimeSettings
    intake: AlertIntake
    executor: Executor
    evaluator: EntryEvaluator
    exits: ExitManager
    pre_open: PreOpenPreparer
    archiver: Archiver
    listener: StreamListener
    backfill: Backfiller
    charges: ChargesRecorder
    journal: JournalRecorder

    async def aclose(self) -> None:
        await self.panel.aclose()
        for client in (self.broker, self.analysis, self.news):
            closer = getattr(client, "aclose", None)
            if closer:
                await closer()
        await self.redis.aclose()
        await self.engine.dispose()


def build_container(
    settings: Settings,
    *,
    clock: Clock | None = None,
    broker: BrokerGateway | None = None,
    analysis: AnalysisGateway | None = None,
    panel: AIPanel | None = None,
    redis: aioredis.Redis | None = None,
    news: NewsSignalsClient | None = None,
    engine: AsyncEngine | None = None,
    calendar: MarketCalendar | None = None,
) -> Container:
    """Overrides exist for tests (fake broker / AI / clock)."""
    engine = engine or create_engine(settings)
    sm = create_sessionmaker(engine)
    clock = clock or Clock()
    calendar = calendar or MarketCalendar(settings)
    # The listener waits stream_block_ms for news, so a read must be allowed to take longer than that
    # (redis-py gives up after 5 seconds by default).
    redis = redis or aioredis.from_url(
        settings.redis_url, decode_responses=True, socket_timeout=settings.stream_block_ms / 1000 + 10
    )
    broker = broker or KiteGateway(
        settings.kite_api_url.rstrip("/") + "/api/v1",
        settings.service_api_key,
        settings.exchange,
        settings.kite_timeout_seconds,
    )
    analysis = analysis or AnalysisServiceClient(settings)
    news = news or NewsSignalsClient(settings.news_api_url)
    panel = panel or AIPanel(
        build_providers(settings.provider_specs(), settings.ai_timeout_seconds),
        timeout=settings.ai_timeout_seconds,
        max_concurrency=settings.ai_max_concurrency,
        refresh_hours=settings.ai_model_refresh_hours,
        rate_limit_cooldown=settings.ai_rate_limit_cooldown_seconds,
    )
    rules = ConsensusRules(
        min_valid_votes=settings.consensus_min_valid_votes,
        min_agree_votes=settings.consensus_min_agree_votes,
        min_agree_ratio=settings.consensus_min_agree_ratio,
        min_confidence=settings.consensus_min_confidence,
        veto_ratio=settings.consensus_veto_ratio,
        veto_confidence=settings.consensus_veto_confidence,
    )
    notifier = Notifier(sm, [LogChannel(), EmailChannel(settings.email_notifications_enabled, settings.notification_email_to)])
    runtime = RuntimeSettings(sm)
    intake = AlertIntake(sm, calendar, clock)
    executor = Executor(settings, sm, broker, notifier, clock)
    charges = ChargesRecorder(settings, engine, sm, broker, calendar, clock)
    journal = JournalRecorder(settings, engine, sm, analysis, calendar, clock)
    evaluator = EntryEvaluator(
        settings=settings,
        engine=engine,
        sessionmaker=sm,
        calendar=calendar,
        clock=clock,
        broker=broker,
        analysis=analysis,
        panel=panel,
        strategy=MajorityEntryConsensus(rules),
        runtime=runtime,
        executor=executor,
        notifier=notifier,
        charges=charges,
        journal=journal,
    )
    exits = ExitManager(
        settings=settings,
        engine=engine,
        sessionmaker=sm,
        calendar=calendar,
        clock=clock,
        broker=broker,
        analysis=analysis,
        panel=panel,
        strategy=MajorityExitConsensus(rules),
        executor=executor,
        notifier=notifier,
        journal=journal,
    )
    return Container(
        settings=settings,
        engine=engine,
        sessionmaker=sm,
        redis=redis,
        clock=clock,
        calendar=calendar,
        broker=broker,
        analysis=analysis,
        news=news,
        panel=panel,
        notifier=notifier,
        runtime=runtime,
        intake=intake,
        executor=executor,
        evaluator=evaluator,
        exits=exits,
        pre_open=PreOpenPreparer(
            settings=settings,
            engine=engine,
            sessionmaker=sm,
            calendar=calendar,
            clock=clock,
            broker=broker,
            analysis=analysis,
            panel=panel,
        ),
        archiver=Archiver(settings, engine, sm, clock, redis),
        listener=StreamListener(settings, redis, intake, evaluator.kick),
        backfill=Backfiller(settings, sm, news, intake, clock, evaluator.kick),
        charges=charges,
        journal=journal,
    )
