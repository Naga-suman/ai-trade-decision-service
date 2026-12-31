"""Provider-neutral AI interfaces.

Business logic only ever sees `LLMProvider` (one vendor API) and `Voter`
(one provider + one model). Adding a vendor = one class implementing
`LLMProvider` and one entry in `registry.PROVIDER_KINDS`.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from typing import Any, Protocol


class ProviderError(Exception):
    def __init__(self, message: str, *, status_code: int | None = None, retry_after: float | None = None) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.retry_after = retry_after


@dataclass(frozen=True)
class ProviderSpec:
    name: str
    kind: str
    api_key: str
    base_url: str
    models: list[str]
    enabled: bool = True
    max_models: int = 5
    free_only: bool = False
    include_regex: str = ""
    exclude_regex: str = ""
    headers: dict[str, str] = field(default_factory=dict)
    timeout: float | None = None  # seconds per call; None = AI_TIMEOUT_SECONDS
    effort: str = "medium"  # how hard the model thinks (kind "anthropic" only)

    @property
    def auto(self) -> bool:
        return any(m.lower() == "auto" for m in self.models)

    @property
    def fixed_models(self) -> list[str]:
        return [m for m in self.models if m.lower() != "auto"]

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> ProviderSpec:
        models = d.get("models") or ["auto"]
        if isinstance(models, str):
            models = [m.strip() for m in models.split(",") if m.strip()]
        return cls(
            name=d["name"],
            kind=d.get("kind", "openai"),
            api_key=d.get("api_key", ""),
            base_url=str(d.get("base_url", "")).rstrip("/"),
            models=list(models),
            enabled=bool(d.get("enabled", True)),
            max_models=int(d.get("max_models", 5)),
            free_only=bool(d.get("free_only", False)),
            include_regex=d.get("include_regex", "") or "",
            exclude_regex=d.get("exclude_regex", "") or "",
            headers=dict(d.get("headers") or {}),
            timeout=d.get("timeout"),
            effort=d.get("effort") or "medium",
        )


class LLMProvider(Protocol):
    spec: ProviderSpec

    async def list_models(self) -> list[str]:
        """Models this account can call, already filtered by the spec's rules."""
        ...

    async def complete(self, model: str, system: str, user: str) -> str:
        """Return the raw text of one completion; the prompt asks for JSON only."""
        ...

    async def aclose(self) -> None: ...


@dataclass(frozen=True)
class Voter:
    provider: str
    model: str

    @property
    def key(self) -> str:
        return f"{self.provider}/{self.model}"


@dataclass
class Vote:
    """One voter's answer. `verdict` is None when the voter abstained (error / bad JSON)."""

    voter: Voter
    verdict: Any | None
    raw_text: str | None = None
    error: str | None = None
    latency_ms: int | None = None

    @property
    def valid(self) -> bool:
        return self.verdict is not None


def filter_models(names: list[str], spec: ProviderSpec) -> list[str]:
    out = []
    inc = re.compile(spec.include_regex, re.I) if spec.include_regex else None
    exc = re.compile(spec.exclude_regex, re.I) if spec.exclude_regex else None
    for n in names:
        if inc and not inc.search(n):
            continue
        if exc and exc.search(n):
            continue
        out.append(n)
    return out


_FENCE = re.compile(r"```(?:json)?\s*(.*?)```", re.S | re.I)


def extract_json(text: str) -> dict[str, Any]:
    """Parse the first JSON object in a model reply (tolerates code fences and chatter).

    Never evaluates anything: json.loads only.
    """
    if not text or not text.strip():
        raise ValueError("empty response")
    candidates = [m.group(1) for m in _FENCE.finditer(text)] + [text]
    for cand in candidates:
        cand = cand.strip()
        try:
            obj = json.loads(cand)
            if isinstance(obj, dict):
                return obj
        except json.JSONDecodeError:
            pass
        start = cand.find("{")
        while start != -1:
            depth, in_str, esc = 0, False, False
            for i in range(start, len(cand)):
                ch = cand[i]
                if in_str:
                    if esc:
                        esc = False
                    elif ch == "\\":
                        esc = True
                    elif ch == '"':
                        in_str = False
                elif ch == '"':
                    in_str = True
                elif ch == "{":
                    depth += 1
                elif ch == "}":
                    depth -= 1
                    if depth == 0:
                        try:
                            obj = json.loads(cand[start : i + 1])
                            if isinstance(obj, dict):
                                return obj
                        except json.JSONDecodeError:
                            pass
                        break
            start = cand.find("{", start + 1)
    raise ValueError("no JSON object found in response")
