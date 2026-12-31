"""Builds providers from settings, discovers their models, and runs every voter in parallel."""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Callable
from typing import Any

from pydantic import BaseModel, ValidationError

from app.ai.base import LLMProvider, ProviderError, ProviderSpec, Vote, Voter, extract_json
from app.ai.providers.anthropic import AnthropicProvider
from app.ai.providers.gemini import GeminiProvider
from app.ai.providers.openai_compatible import OpenAICompatibleProvider

log = logging.getLogger(__name__)

# kind -> constructor(spec, timeout). Register new vendor kinds here.
PROVIDER_KINDS: dict[str, Callable[[ProviderSpec, float], LLMProvider]] = {
    "openai": OpenAICompatibleProvider,
    "gemini": GeminiProvider,
    "anthropic": AnthropicProvider,
}

MODEL_GONE_COOLDOWN_S = 3600


def build_providers(spec_dicts: list[dict[str, Any]], timeout: float) -> list[LLMProvider]:
    providers: list[LLMProvider] = []
    for d in spec_dicts:
        spec = ProviderSpec.from_dict(d)
        if not spec.enabled:
            continue
        if not spec.api_key:
            log.warning("AI provider %s is enabled but has no API key; skipping it", spec.name)
            continue
        factory = PROVIDER_KINDS.get(spec.kind)
        if factory is None:
            log.error("AI provider %s has unknown kind %r; skipping it", spec.name, spec.kind)
            continue
        providers.append(factory(spec, spec.timeout or timeout))
    return providers


class AIPanel:
    """All (provider, model) voters. Each question goes to every voter at once."""

    def __init__(
        self,
        providers: list[LLMProvider],
        *,
        timeout: float = 25.0,
        max_concurrency: int = 8,
        refresh_hours: float = 6,
        rate_limit_cooldown: float = 60,
    ) -> None:
        self.providers = {p.spec.name: p for p in providers}
        self.timeout = timeout
        self.refresh_seconds = refresh_hours * 3600
        self.rate_limit_cooldown = rate_limit_cooldown
        self._sem = asyncio.Semaphore(max_concurrency)
        self._voters: list[Voter] = []
        self._refreshed_at: float | None = None
        self._refresh_lock = asyncio.Lock()
        self._cooldown_until: dict[str, float] = {}
        self._cooldown_reason: dict[str, str] = {}

    # -- model discovery ---------------------------------------------------------
    async def refresh_models(self) -> list[Voter]:
        async with self._refresh_lock:
            voters: list[Voter] = []
            for name, provider in self.providers.items():
                spec = provider.spec
                models = list(spec.fixed_models)
                if spec.auto:
                    try:
                        found = await provider.list_models()
                        found = [m for m in found if m not in models]
                        if spec.max_models > 0:
                            found = found[: max(0, spec.max_models - len(models))]
                        models += found
                    except Exception as exc:  # discovery failure must not stop the fixed models
                        log.error("model discovery failed for %s: %s", name, exc)
                voters += [Voter(name, m) for m in models]
            self._voters = voters
            self._refreshed_at = time.monotonic()
            log.info("AI voters (%d): %s", len(voters), ", ".join(v.key for v in voters) or "none")
            return voters

    async def voters(self) -> list[Voter]:
        if self._refreshed_at is None or time.monotonic() - self._refreshed_at > self.refresh_seconds:
            await self.refresh_models()
        return list(self._voters)

    def status(self) -> list[dict[str, Any]]:
        now = time.monotonic()
        return [
            {
                "voter": v.key,
                "cooling_down_seconds": max(0, round(self._cooldown_until.get(v.key, 0) - now)),
                "last_problem": self._cooldown_reason.get(v.key),
            }
            for v in self._voters
        ]

    def _active(self, voters: list[Voter]) -> list[Voter]:
        now = time.monotonic()
        return [v for v in voters if self._cooldown_until.get(v.key, 0) <= now]

    def _cool(self, voter: Voter, seconds: float, reason: str) -> None:
        self._cooldown_until[voter.key] = time.monotonic() + seconds
        self._cooldown_reason[voter.key] = reason

    # -- voting ----------------------------------------------------------------
    async def vote(self, system: str, user: str, schema: type[BaseModel]) -> list[Vote]:
        voters = self._active(await self.voters())
        if not voters:
            return []
        return list(await asyncio.gather(*(self._ask(v, system, user, schema) for v in voters)))

    async def _ask(self, voter: Voter, system: str, user: str, schema: type[BaseModel]) -> Vote:
        provider = self.providers[voter.provider]
        timeout = provider.spec.timeout or self.timeout
        started = time.monotonic()
        raw: str | None = None
        last_error = "unknown"
        async with self._sem:
            for attempt in range(2):  # one retry, only for server errors / timeouts
                try:
                    raw = await asyncio.wait_for(provider.complete(voter.model, system, user), timeout)
                    break
                except ProviderError as exc:
                    last_error = str(exc)
                    if exc.status_code == 429:
                        self._cool(voter, exc.retry_after or self.rate_limit_cooldown, "rate limited")
                        break
                    if exc.status_code in (401, 403):
                        self._cool(voter, MODEL_GONE_COOLDOWN_S, f"auth error {exc.status_code}")
                        break
                    if exc.status_code in (400, 404):
                        self._cool(voter, MODEL_GONE_COOLDOWN_S, f"model rejected request ({exc.status_code})")
                        break
                    if attempt == 0 and (exc.status_code is None or exc.status_code >= 500):
                        continue
                    break
                except TimeoutError:
                    last_error = f"timeout after {timeout}s"
                    if attempt == 0:
                        continue
                except Exception as exc:  # network errors etc.
                    last_error = f"{type(exc).__name__}: {exc}"
                    if attempt == 0:
                        continue
        latency = int((time.monotonic() - started) * 1000)
        if raw is None:
            log.warning("voter %s abstained: %s", voter.key, last_error)
            return Vote(voter, None, None, last_error, latency)
        try:
            verdict = schema.model_validate(extract_json(raw))
        except (ValueError, ValidationError) as exc:
            msg = f"invalid answer: {str(exc)[:300]}"
            log.warning("voter %s abstained: %s", voter.key, msg)
            return Vote(voter, None, raw, msg, latency)
        return Vote(voter, verdict, raw, None, latency)

    async def aclose(self) -> None:
        for p in self.providers.values():
            await p.aclose()
