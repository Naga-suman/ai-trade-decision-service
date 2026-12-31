"""Edges: AI provider HTTP formats + model discovery, the parallel panel, Redis stream intake, backfill, API."""

from __future__ import annotations

import asyncio
import json
from datetime import timedelta

import httpx
import respx
from httpx import ASGITransport, AsyncClient
from sqlalchemy import select

from app.ai.base import ProviderError, ProviderSpec
from app.ai.providers.gemini import GeminiProvider
from app.ai.providers.openai_compatible import OpenAICompatibleProvider
from app.ai.registry import AIPanel, build_providers
from app.container import build_container
from app.gateways.news import article_to_alert_payload
from app.main import create_app
from app.models import Alert, AlertTicker
from app.schemas import AIEntryVerdict
from tests.conftest import alert, buy, no_trade

# ------------------------------------------------------------------ providers


def spec(**kw):
    base = dict(name="groq", kind="openai", api_key="k", base_url="https://api.test/v1", models=["auto"])
    return ProviderSpec.from_dict({**base, **kw})


@respx.mock
async def test_openai_compatible_falls_back_without_json_mode():
    route = respx.post("https://api.test/v1/chat/completions").mock(
        side_effect=[
            httpx.Response(400, json={"error": "response_format not supported"}),
            httpx.Response(200, json={"choices": [{"message": {"content": '{"x": 1}'}}]}),
        ]
    )
    p = OpenAICompatibleProvider(spec(), timeout=5)
    assert await p.complete("m", "sys", "user") == '{"x": 1}'
    first, second = (json.loads(c.request.content) for c in route.calls)
    assert "response_format" in first and "response_format" not in second
    assert route.calls[0].request.headers["authorization"] == "Bearer k"
    await p.aclose()


@respx.mock
async def test_discovery_filters_models():
    respx.get("https://api.test/v1/models").mock(
        return_value=httpx.Response(
            200,
            json={
                "data": [
                    {"id": "llama-3.3-70b-versatile"},
                    {"id": "whisper-large-v3"},
                    {"id": "meta-llama/llama-guard-4"},
                    {"id": "qwen/qwen3-32b"},
                ]
            },
        )
    )
    p = OpenAICompatibleProvider(spec(exclude_regex="whisper|guard"), timeout=5)
    assert await p.list_models() == ["llama-3.3-70b-versatile", "qwen/qwen3-32b"]
    await p.aclose()


@respx.mock
async def test_openrouter_free_only():
    respx.get("https://api.test/v1/models").mock(
        return_value=httpx.Response(
            200,
            json={
                "data": [
                    {"id": "a/model:free", "pricing": {"prompt": "0", "completion": "0"}},
                    {"id": "b/paid", "pricing": {"prompt": "0.000001", "completion": "0.000002"}},
                    {"id": "c/zero", "pricing": {"prompt": "0", "completion": "0"}},
                    {"id": "d/img:free", "architecture": {"output_modalities": ["image"]}},
                ]
            },
        )
    )
    p = OpenAICompatibleProvider(spec(name="openrouter", free_only=True), timeout=5)
    assert await p.list_models() == ["a/model:free", "c/zero"]
    await p.aclose()


@respx.mock
async def test_gemini_format_and_discovery():
    base = "https://gem.test/v1beta"
    respx.get(f"{base}/models").mock(
        return_value=httpx.Response(
            200,
            json={
                "models": [
                    {"name": "models/gemini-2.5-flash", "supportedGenerationMethods": ["generateContent"]},
                    {"name": "models/text-embedding-004", "supportedGenerationMethods": ["embedContent"]},
                    {"name": "models/gemini-2.0-flash-exp", "supportedGenerationMethods": ["generateContent"]},
                ]
            },
        )
    )
    gen = respx.post(f"{base}/models/gemini-2.5-flash:generateContent").mock(
        return_value=httpx.Response(
            200, json={"candidates": [{"content": {"parts": [{"text": "hmm", "thought": True}, {"text": '{"ok": 1}'}]}}]}
        )
    )
    p = GeminiProvider(
        spec(name="gemini", kind="gemini", base_url=base, include_regex="^gemini-", exclude_regex="exp"), timeout=5
    )
    assert await p.list_models() == ["gemini-2.5-flash"]
    assert await p.complete("gemini-2.5-flash", "sys", "user") == '{"ok": 1}'
    req = gen.calls[0].request
    assert req.headers["x-goog-api-key"] == "k" and "key=" not in str(req.url)
    assert json.loads(req.content)["generationConfig"]["responseMimeType"] == "application/json"
    await p.aclose()


def test_providers_without_keys_are_skipped():
    providers = build_providers(
        [{"name": "a", "kind": "openai", "api_key": "", "base_url": "x"}, {"name": "b", "kind": "nope", "api_key": "k"}],
        5,
    )
    assert providers == []


class ScriptedProvider:
    def __init__(self, name, models, replies):
        self.spec = ProviderSpec.from_dict({"name": name, "api_key": "k", "base_url": "x", "models": models})
        self.replies = replies
        self.calls = 0

    async def list_models(self):
        return []

    async def complete(self, model, system, user):
        self.calls += 1
        r = self.replies[model]
        if isinstance(r, Exception):
            raise r
        if r == "slow":
            await asyncio.sleep(5)
        return r

    async def aclose(self):
        pass


async def test_panel_runs_all_voters_in_parallel_and_handles_failures():
    good = json.dumps(buy())
    p1 = ScriptedProvider("groq", ["a", "b"], {"a": good, "b": ProviderError("busy", status_code=429)})
    p2 = ScriptedProvider("gemini", ["c", "d"], {"c": "not json", "d": "slow"})
    p3 = ScriptedProvider("openrouter", ["e"], {"e": "```json\n" + good + "\n```"})
    panel = AIPanel([p1, p2, p3], timeout=0.3)
    votes = await panel.vote("s", "u", AIEntryVerdict)
    by = {v.voter.key: v for v in votes}
    assert by["groq/a"].valid and by["openrouter/e"].valid
    assert not by["groq/b"].valid and not by["gemini/c"].valid and "timeout" in by["gemini/d"].error
    # rate-limited model is cooling down and skipped next time
    votes = await panel.vote("s", "u", AIEntryVerdict)
    assert "groq/b" not in {v.voter.key for v in votes}


# ------------------------------------------------------------------ stream intake


async def test_stream_listener_stores_then_acks(container):
    r, s = container.redis, container.settings
    await r.xadd(s.alert_stream, {"payload": json.dumps(alert(60))})  # written before the group existed
    listener = container.listener
    await listener.ensure_group()
    entries = await r.xreadgroup(s.consumer_group, s.consumer_name, {s.alert_stream: ">"}, count=10)
    assert await listener._process(entries) == 1
    assert await listener.pending_count() == 0
    async with container.sessionmaker() as sess:
        row = await sess.scalar(select(Alert).where(Alert.article_id == 60))
    assert row.source == "STREAM" and row.stream_id


async def test_stream_message_stays_pending_when_db_write_fails(container, monkeypatch):
    r, s = container.redis, container.settings
    listener = container.listener
    await listener.ensure_group()
    await r.xadd(s.alert_stream, {"payload": json.dumps(alert(61))})

    async def boom(*a, **k):
        raise RuntimeError("db down")

    monkeypatch.setattr(container.intake, "store", boom)
    entries = await r.xreadgroup(s.consumer_group, s.consumer_name, {s.alert_stream: ">"}, count=10)
    assert await listener._process(entries) == 0
    assert await listener.pending_count() == 1

    monkeypatch.undo()  # DB is back: the pending message is re-read and stored
    assert await listener.drain_own_pending() == 1
    assert await listener.pending_count() == 0


# ------------------------------------------------------------------ backfill


def test_article_to_alert_payload_mirrors_news_signals_rule():
    art = {
        "id": 5,
        "tickers": ["INFY"],
        "sentiment_score": 0.75,
        "trading_metadata": {"is_first_report": True},
        "canonical_url": "u",
        "title": "t",
        "published_at": "2026-12-14T04:00:00+00:00",
        "ingested_at": "2026-12-14T04:01:00+00:00",
    }
    assert article_to_alert_payload(art, 0.7)["article_id"] == 5
    assert article_to_alert_payload({**art, "sentiment_score": 0.2}, 0.7) is None
    assert article_to_alert_payload({**art, "sentiment_score": 0.2, "trading_metadata": {"is_breaking": True}}, 0.7)
    assert article_to_alert_payload({**art, "trading_metadata": {"historical": True}}, 0.7) is None
    assert article_to_alert_payload({**art, "tickers": []}, 0.7) is None


async def test_backfill_recovers_missing_alerts(container):
    class News:
        async def articles_since(self, since):
            return [
                {
                    "id": 70,
                    "tickers": ["TCS"],
                    "sentiment_score": -0.9,
                    "trading_metadata": {},
                    "canonical_url": "u",
                    "title": "TCS loses deal",
                    "ingested_at": "2026-12-14T04:20:00+00:00",
                },
                {"id": 71, "tickers": ["TCS"], "sentiment_score": 0.1, "trading_metadata": {}, "ingested_at": None},
            ]

    container.backfill.client = News()
    assert await container.backfill.run() == {"articles": 2, "recovered": 1}
    assert await container.backfill.run() == {"articles": 2, "recovered": 0}  # idempotent


# ------------------------------------------------------------------ API


async def api(container):
    app = create_app(container, start_workers=False)
    return app, AsyncClient(transport=ASGITransport(app=app), base_url="http://t")


async def test_api_trading_flags_alerts_and_auth(container, panel):
    app, client = await api(container)
    async with app.router.lifespan_context(app), client:
        r = await client.put("/api/v1/settings/trading", json={"delivery_enabled": True})
        assert r.json() == {"trading_enabled": True, "intraday_enabled": True, "delivery_enabled": True, "dry_run": True}
        r = await client.put("/api/v1/settings/trading", json={"intraday_enabled": False})
        assert r.json()["intraday_enabled"] is False and r.json()["delivery_enabled"] is True

        r = await client.post("/api/v1/evaluate", json=alert(80))
        alert_id = r.json()["alert_id"]
        assert (await client.post("/api/v1/evaluate", json=alert(80))).status_code == 409

        panel.answers = [buy(product="DELIVERY", stop_loss=990, target=1020)] * 3
        await client.post("/api/v1/jobs/dispatch/run")
        body = (await client.get("/api/v1/alerts", params={"order_placed": False})).json()
        assert body["total"] == 1 and body["items"][0]["ticker_statuses"][0]["status"] == "DRY_RUN"
        detail = (await client.get(f"/api/v1/alerts/{alert_id}")).json()
        assert len(detail["decisions"][0]["provider_responses"]) == 3
        positions = (await client.get("/api/v1/positions", params={"status": "OPEN"})).json()
        assert positions[0]["product"] == "CNC"

        r = (await client.post(f"/api/v1/alerts/{alert_id}/reprocess")).json()
        assert r["queued"] == 0 and r["skipped"] == [{"symbol": "INFY", "status": "DRY_RUN"}]
        assert (await client.get("/health")).json()["checks"]["database"] == "ok"

        container.settings.service_api_key = "secret"
        assert (await client.get("/api/v1/alerts")).status_code == 401
        assert (await client.get("/api/v1/alerts", headers={"X-API-Key": "secret"})).status_code == 200
    async with container.sessionmaker() as s:
        assert (await s.execute(select(AlertTicker))).scalars().first().status == "DRY_RUN"


async def test_scan_sent_lists_scan_alerts_due_today_or_later(container, clock, panel):
    from tests.conftest import MON_10_00_IST

    panel.answers = [no_trade()] * 3
    scan = {"title": "Technical scan (day candles, not news): X reads Strong bearish"}
    app, client = await api(container)
    async with app.router.lifespan_context(app), client:
        clock.set(MON_10_00_IST - timedelta(days=3, hours=1))  # Friday 09:00: evaluated that day
        await client.post("/api/v1/evaluate", json=alert(90, tickers=["OLD"], **scan))
        clock.set(MON_10_00_IST - timedelta(days=3))
        await container.evaluator.dispatch()
        clock.set(MON_10_00_IST - timedelta(days=3) + timedelta(hours=10))  # Friday 20:00: deferred to Monday
        await client.post("/api/v1/evaluate", json=alert(91, tickers=["MGL"], **scan))
        clock.set(MON_10_00_IST)
        await client.post("/api/v1/evaluate", json=alert(92, tickers=["IOC"], **scan))
        await client.post("/api/v1/evaluate", json=alert(93, tickers=["TCS"]))  # news, not a scan
        body = (await client.get("/api/v1/scan/sent")).json()
        assert body["symbols"] == ["IOC", "MGL"]
        # Still counted once evaluated, although that clears when it was due.
        await container.evaluator.dispatch()
        async with container.sessionmaker() as s:
            rows = (await s.execute(select(AlertTicker).where(AlertTicker.symbol == "MGL"))).scalars().all()
        assert [t.eligible_at for t in rows if t.status == "NO_TRADE"] == [None]
        assert (await client.get("/api/v1/scan/sent")).json()["symbols"] == ["IOC", "MGL"]
        clock.set(MON_10_00_IST + timedelta(days=1))  # a new day starts empty
        assert (await client.get("/api/v1/scan/sent")).json()["symbols"] == []


async def test_redis_reads_may_take_longer_than_the_listener_waits(settings, broker, panel):
    c = build_container(settings, broker=broker, panel=panel)
    assert c.redis.connection_pool.connection_kwargs["socket_timeout"] > settings.stream_block_ms / 1000
    await c.aclose()
