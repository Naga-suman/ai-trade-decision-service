"""Google Gemini (Generative Language API). The key travels in a header, never in the URL."""

from __future__ import annotations

from typing import Any

import httpx

from app.ai.base import ProviderError, ProviderSpec, filter_models
from app.ai.providers.openai_compatible import _retry_after


class GeminiProvider:
    def __init__(self, spec: ProviderSpec, timeout: float, client: httpx.AsyncClient | None = None) -> None:
        self.spec = spec
        headers = {"x-goog-api-key": spec.api_key}
        self._client = client or httpx.AsyncClient(base_url=spec.base_url, headers=headers, timeout=timeout)
        if client is not None:
            self._client.headers.update(headers)

    async def aclose(self) -> None:
        await self._client.aclose()

    async def list_models(self) -> list[str]:
        names: list[str] = []
        page_token: str | None = None
        for _ in range(10):
            params: dict[str, Any] = {"pageSize": 100}
            if page_token:
                params["pageToken"] = page_token
            resp = await self._client.get("/models", params=params)
            if resp.status_code >= 400:
                raise ProviderError(f"gemini model list HTTP {resp.status_code}", status_code=resp.status_code)
            data = resp.json()
            for m in data.get("models", []):
                if "generateContent" not in (m.get("supportedGenerationMethods") or []):
                    continue
                names.append(str(m.get("name", "")).removeprefix("models/"))
            page_token = data.get("nextPageToken")
            if not page_token:
                break
        return filter_models(sorted(set(names)), self.spec)

    async def complete(self, model: str, system: str, user: str) -> str:
        body = {
            "systemInstruction": {"parts": [{"text": system}]},
            "contents": [{"role": "user", "parts": [{"text": user}]}],
            "generationConfig": {"temperature": 0.1, "responseMimeType": "application/json"},
        }
        resp = await self._client.post(f"/models/{model}:generateContent", json=body)
        if resp.status_code >= 400:
            raise ProviderError(
                f"gemini/{model} HTTP {resp.status_code}: {resp.text[:300]}",
                status_code=resp.status_code,
                retry_after=_retry_after(resp),
            )
        data = resp.json()
        try:
            parts = data["candidates"][0]["content"]["parts"]
        except (KeyError, IndexError, TypeError) as exc:
            reason = (data.get("promptFeedback") or {}).get("blockReason") or "no candidates"
            raise ProviderError(f"gemini/{model} returned no text ({reason})") from exc
        # Thinking models may emit thought parts first; keep only answer text.
        return "".join(p.get("text", "") for p in parts if isinstance(p, dict) and not p.get("thought"))
