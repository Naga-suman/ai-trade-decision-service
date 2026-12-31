"""Claude voter: what is sent, and how each kind of reply reaches the panel. No network."""

from __future__ import annotations

import json

import anthropic
import httpx2
import pytest

from app.ai.base import ProviderError, ProviderSpec
from app.ai.providers.anthropic import AnthropicProvider
from app.ai.registry import AIPanel, build_providers
from app.config import Settings
from app.schemas import AIEntryVerdict
from tests.conftest import buy


def message(text: str = "", stop: str = "end_turn") -> dict:
    return {
        "id": "msg_1",
        "type": "message",
        "role": "assistant",
        "model": "claude-opus-5-6",
        "content": [{"type": "thinking", "thinking": "", "signature": "s"}, {"type": "text", "text": text}],
        "stop_reason": stop,
        "stop_sequence": None,
        "usage": {"input_tokens": 10, "output_tokens": 5},
    }


def provider(*responses: httpx2.Response, **spec) -> tuple[AnthropicProvider, list[httpx2.Request]]:
    queue, seen = list(responses), []

    def handle(request: httpx2.Request) -> httpx2.Response:
        seen.append(request)
        return queue.pop(0)

    client = anthropic.AsyncAnthropic(
        api_key="k", max_retries=0, http_client=httpx2.AsyncClient(transport=httpx2.MockTransport(handle))
    )
    d = {"name": "anthropic", "kind": "anthropic", "api_key": "k", "models": ["claude-opus-5-6"], "effort": "low", **spec}
    return AnthropicProvider(ProviderSpec.from_dict(d), 5, client), seen


async def test_request_and_answer():
    p, seen = provider(httpx2.Response(200, json=message('{"x": 1}')), httpx2.Response(200, json=message('{"x": 2}')))
    assert await p.complete("claude-opus-5-6", "sys", "user") == '{"x": 1}'
    assert await p.complete("claude-haiku-5-5", "sys", "user") == '{"x": 2}'
    body, haiku = (json.loads(r.content) for r in seen)
    assert seen[0].headers["authorization"] == "Bearer k"
    assert (body["model"], body["system"], body["output_config"]) == ("claude-opus-5-6", "sys", {"effort": "low"})
    assert body["fallbacks"] == "default" and "server-side-fallback" in seen[0].headers["anthropic-beta"]
    assert "temperature" not in body and "fallbacks" not in haiku
    await p.aclose()


@pytest.mark.parametrize("stop", ["refusal", "max_tokens"])
async def test_unfinished_answers_are_abstentions(stop):
    p, _ = provider(httpx2.Response(200, json=message('{"x": 1}', stop)))
    with pytest.raises(ProviderError, match=stop):
        await p.complete("claude-opus-5-6", "sys", "user")


async def test_errors_keep_status_and_retry_after():
    err = {"type": "error", "error": {"type": "rate_limit_error", "message": "slow down"}}
    p, _ = provider(httpx2.Response(429, json=err, headers={"retry-after": "7"}))
    with pytest.raises(ProviderError) as e:
        await p.complete("claude-opus-5-6", "sys", "user")
    assert (e.value.status_code, e.value.retry_after) == (429, 7.0)


async def test_claude_votes_in_the_panel():
    p, seen = provider(httpx2.Response(200, json=message(json.dumps(buy()))))
    (vote,) = await AIPanel([p]).vote("s", "u", AIEntryVerdict)
    assert vote.valid and vote.verdict.action == "BUY" and len(seen) == 1


async def test_refusal_is_not_asked_twice():
    p, seen = provider(httpx2.Response(200, json=message(stop="refusal")))
    (vote,) = await AIPanel([p]).vote("s", "u", AIEntryVerdict)
    assert not vote.valid and len(seen) == 1


def test_claude_is_used_only_with_a_key(settings: Settings):
    def names(s):
        return [p.spec.name for p in build_providers(s.provider_specs(), 25)]

    assert names(settings) == []
    with_key = settings.model_copy(update={"anthropic_api_key": "k"})
    assert names(with_key) == ["anthropic"]
    (claude,) = build_providers(with_key.provider_specs(), 25)
    assert claude.spec.fixed_models == ["claude-opus-5-6", "claude-sonnet-5-6"] and claude.spec.timeout == 60
