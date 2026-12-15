"""Any OpenAI-style chat-completions API: OpenRouter, Groq, and future ones (DeepSeek, Together, Ollama...)."""

from __future__ import annotations

from typing import Any

import httpx

from app.ai.base import ProviderError, ProviderSpec, filter_models


def _retry_after(resp: httpx.Response) -> float | None:
    try:
        return float(resp.headers.get("retry-after", ""))
    except ValueError:
        return None


class OpenAICompatibleProvider:
    def __init__(self, spec: ProviderSpec, timeout: float, client: httpx.AsyncClient | None = None) -> None:
        self.spec = spec
        headers = {"Authorization": f"Bearer {spec.api_key}", **spec.headers}
        self._client = client or httpx.AsyncClient(base_url=spec.base_url, headers=headers, timeout=timeout)
        if client is not None:
            self._client.headers.update(headers)

    async def aclose(self) -> None:
        await self._client.aclose()

    async def list_models(self) -> list[str]:
        resp = await self._client.get("/models")
        if resp.status_code >= 400:
            raise ProviderError(f"{self.spec.name} model list HTTP {resp.status_code}", status_code=resp.status_code)
        data = resp.json().get("data", [])
        names: list[str] = []
        for m in data:
            mid = m.get("id")
            if not mid or m.get("active") is False:
                continue
            if self.spec.free_only and not self._is_free(m):
                continue
            arch = m.get("architecture") or {}
            outputs = arch.get("output_modalities")
            if outputs and "text" not in outputs:
                continue
            names.append(mid)
        return filter_models(sorted(names), self.spec)

    @staticmethod
    def _is_free(model: dict[str, Any]) -> bool:
        if str(model.get("id", "")).endswith(":free"):
            return True
        pricing = model.get("pricing") or {}
        try:
            return float(pricing.get("prompt", 1)) == 0 and float(pricing.get("completion", 1)) == 0
        except (TypeError, ValueError):
            return False

    async def complete(self, model: str, system: str, user: str) -> str:
        body: dict[str, Any] = {
            "model": model,
            "messages": [{"role": "system", "content": system}, {"role": "user", "content": user}],
            "temperature": 0.1,
            "response_format": {"type": "json_object"},
        }
        resp = await self._client.post("/chat/completions", json=body)
        if resp.status_code == 400 and "response_format" in resp.text:
            body.pop("response_format")  # model doesn't support JSON mode; the prompt still demands JSON
            resp = await self._client.post("/chat/completions", json=body)
        if resp.status_code >= 400:
            raise ProviderError(
                f"{self.spec.name}/{model} HTTP {resp.status_code}: {resp.text[:300]}",
                status_code=resp.status_code,
                retry_after=_retry_after(resp),
            )
        data = resp.json()
        if "error" in data:
            raise ProviderError(f"{self.spec.name}/{model} error: {str(data['error'])[:300]}")
        try:
            content = data["choices"][0]["message"]["content"]
        except (KeyError, IndexError, TypeError) as exc:
            raise ProviderError(f"{self.spec.name}/{model} unexpected response shape") from exc
        if isinstance(content, list):  # some providers return content parts
            content = "".join(p.get("text", "") for p in content if isinstance(p, dict))
        return content or ""
