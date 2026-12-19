"""What the service writes to the activity log, and that archived days stay readable."""

from __future__ import annotations

import base64
import gzip
import json
from datetime import timedelta

import httpx
import pytest

from app.activity import activity
from app.gateways.analysis import AnalysisServiceClient
from app.gateways.kite import GatewayError
from app.main import create_app
from app.scheduler import _safe
from tests.conftest import alert, buy, scan, signals


@pytest.fixture
async def events(container):
    """Call it to get every event logged so far."""
    activity.start(container.redis, "ai", "activity:events")

    async def read() -> list[dict]:
        await activity.flush()
        out = []
        for _, m in await container.redis.xrange("activity:events"):
            out.append(json.loads(m["e"] if "e" in m else gzip.decompress(base64.b64decode(m["z"]))))
        return out

    yield read
    await activity.stop()


async def trade(container, panel, article_id=1):
    panel.answers = [buy()] * 3
    alert_id = await container.intake.store(alert(article_id), source="STREAM", stream_id="5-0")
    await container.evaluator.dispatch()
    return alert_id


async def test_one_alert_can_be_followed_from_arrival_to_exit(container, panel, broker, events):
    await trade(container, panel)
    broker.ltp = 1020  # past the target
    await container.exits.run()
    log = await events()
    of = lambda kind: [e for e in log if e["type"] == kind]  # noqa: E731
    assert of("alert.received")[0]["article_id"] == 1 and of("alert.received")[0]["data"]["stream_id"] == "5-0"
    assert [e["status"] for e in of("stock.status")] == ["PENDING", "EVALUATING", "DRY_RUN"]
    assert all(e["symbol"] == "INFY" and e["article_id"] == 1 for e in of("stock.status"))
    entry = of("decision.saved")[0]
    assert entry["status"] == "BUY" and len(entry["data"]["votes"]) == 3 and entry["data"]["votes"][0]["action"] == "BUY"
    assert entry["data"]["considered"]["analysis"]["intraday_15m"]["up_share"] == 0.75
    risk = of("decision.updated")[0]["data"]["risk_result"]
    assert any(c["rule"] == "ANALYSIS_DISAGREES" for c in risk["checks"])
    assert [e["status"] for e in of("trade.status")] == ["OPEN", "CLOSED"]
    assert of("trade.status")[1]["data"]["exit_reason"] == "TARGET"
    # everything of one evaluation carries the same id; the exit check has its own
    assert entry["evaluation_id"] == of("trade.status")[0]["evaluation_id"] == of("stock.status")[2]["evaluation_id"]
    assert of("trade.status")[1]["evaluation_id"] not in (None, entry["evaluation_id"])


async def test_analysis_calls_and_the_full_response_are_logged(container, settings, clock, events):
    def answer(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("summary"):
            return httpx.Response(404, json={"detail": "no futures"})
        if request.url.path.endswith("scan-by-symbol"):
            candle = {"timestamp": clock.now().isoformat(), "close": 1}
            return httpx.Response(200, json={**scan(), "candles": [candle, candle]})
        return httpx.Response(200, json=signals())

    http = httpx.AsyncClient(transport=httpx.MockTransport(answer), base_url="http://analysis/api/v1")
    client = AnalysisServiceClient(settings, http)
    now = container.calendar.local(clock.now())
    await client.analyze_stock("INFY", now, calls=("scan_15m", "signals_15m", "futures"))
    log = await events()
    calls = {e["data"]["call"]: e["status"] for e in log if e["type"] == "analysis.call"}
    assert calls == {"scan_15m": "OK", "signals_15m": "OK", "futures": "FAILED"}
    done = log[-1]
    assert (done["type"], done["status"], done["symbol"]) == ("analysis.completed", "PARTIAL", "INFY")
    assert done["response"]["signals_15m"] == signals() and done["response"]["scan_15m"]["candles"] == "2 candles"

    clock.advance(timedelta(hours=3)) if hasattr(clock, "advance") else clock.set(clock.now() + timedelta(hours=3))
    with pytest.raises(GatewayError):
        await client.analyze_stock("INFY", now + timedelta(days=2), calls=("scan_15m",))
    failed = (await events())[-1]
    assert (failed["type"], failed["status"]) == ("analysis.completed", "FAILED") and "out of date" in failed["message"]


async def test_jobs_are_logged(events):
    async def good():
        return {"moved": 3}

    async def bad():
        raise RuntimeError("no")

    await _safe("archive", good)
    await _safe("charges", bad)
    first, second = await events()
    assert (first["status"], first["data"]) == ("OK", {"job": "archive", "result": {"moved": 3}})
    assert second["status"] == "FAILED" and second["message"] == "charges: RuntimeError: no"


async def test_archived_alerts_decisions_and_positions_stay_readable(container, panel, broker, clock):
    alert_id = await trade(container, panel)
    broker.ltp = 1020
    await container.exits.run()
    app = create_app(container, start_workers=False)
    app.state.container = container
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://t/api/v1") as api:

        async def view():
            alerts = (await api.get("/alerts", params={"day": "2026-12-14", "symbol": "infy"})).json()
            detail = (await api.get(f"/alerts/{alert_id}")).json()
            decision = (await api.get(f"/decisions/{detail['decisions'][0]['id']}")).json()
            positions = (await api.get("/positions", params={"status": "CLOSED"})).json()
            for row in (*alerts["items"], *alerts["items"][0]["ticker_statuses"], detail, *detail["tickers"]):
                row.pop("archived_at", None)
            for row in (decision, *detail["decisions"], *positions):
                row.pop("archived_at", None)
                for answer in row.get("provider_responses", []):
                    answer.pop("archived_at", None)
            return alerts, detail, decision, positions

        before = await view()
        assert before[0]["total"] == 1 and len(before[2]["provider_responses"]) == 3 and len(before[3]) == 1
        clock.set(clock.now() + timedelta(days=10))
        await container.charges.run()
        moved = await container.archiver.run()
        assert moved["alerts"] == 1 and moved["positions"] == 1 and moved["decisions"] >= 1
        after = await view()
    assert after[0] == before[0] and after[2] == before[2]
    assert after[1]["tickers"] == before[1]["tickers"] and after[1]["decisions"] == before[1]["decisions"]
    assert [p["id"] for p in after[3]] == [p["id"] for p in before[3]]
