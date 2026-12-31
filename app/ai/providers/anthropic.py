"""Claude, through the official Anthropic SDK."""

from __future__ import annotations

import anthropic

from app.ai.base import ProviderError, ProviderSpec, filter_models

# Room for thinking (always on for these models, billed as output) plus the short JSON answer.
MAX_TOKENS = 16_000
FALLBACK_BETA = "server-side-fallback-2026-07-01"


class AnthropicProvider:
    def __init__(self, spec: ProviderSpec, timeout: float, client: anthropic.AsyncAnthropic | None = None) -> None:
        self.spec = spec
        # No SDK retries: the panel has its own retry and cooldown rules.
        self._client = client or anthropic.AsyncAnthropic(
            api_key=spec.api_key, base_url=spec.base_url or None, timeout=timeout, max_retries=0
        )

    async def aclose(self) -> None:
        await self._client.close()

    async def list_models(self) -> list[str]:
        try:
            names = [m.id async for m in self._client.models.list()]
        except anthropic.AnthropicError as exc:
            raise _provider_error("model list", exc) from exc
        return filter_models(names, self.spec)

    async def complete(self, model: str, system: str, user: str) -> str:
        extra = {}
        if not model.startswith("claude-haiku"):
            # When a safety filter declines a request, let the API ask its recommended substitute model.
            extra = {"betas": [FALLBACK_BETA], "fallbacks": "default"}
        try:
            reply = await self._client.beta.messages.create(
                model=model,
                max_tokens=MAX_TOKENS,
                system=system,
                messages=[{"role": "user", "content": user}],
                output_config={"effort": self.spec.effort},
                **extra,
            )
        except anthropic.AnthropicError as exc:
            raise _provider_error(model, exc) from exc
        if reply.stop_reason != "end_turn":
            # Refused or cut short: an abstention. 422 = asking again would not help.
            raise ProviderError(f"anthropic/{model} stopped early: {reply.stop_reason}", status_code=422)
        return "".join(block.text for block in reply.content if block.type == "text")


def _provider_error(what: str, exc: anthropic.AnthropicError) -> ProviderError:
    status = retry_after = None
    if isinstance(exc, anthropic.APIStatusError):
        status = exc.status_code
        try:
            retry_after = float(exc.response.headers.get("retry-after", ""))
        except ValueError:
            pass
    return ProviderError(f"anthropic/{what}: {type(exc).__name__}: {str(exc)[:300]}", status_code=status, retry_after=retry_after)
