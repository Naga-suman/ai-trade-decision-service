"""Versioned prompt templates (app/prompts/<name>_<version>.md), split into system and user parts."""

from __future__ import annotations

from functools import lru_cache
from pathlib import Path
from string import Template

PROMPT_DIR = Path(__file__).resolve().parent.parent / "prompts"
SEPARATOR = "---USER---"


@lru_cache
def _load(name: str, version: str) -> tuple[Template, Template]:
    text = (PROMPT_DIR / f"{name}_{version}.md").read_text(encoding="utf-8")
    system, user = text.split(SEPARATOR, 1)
    return Template(system.strip()), Template(user.strip())


def render(name: str, version: str, **values: object) -> tuple[str, str]:
    system, user = _load(name, version)
    vals = {k: ("" if v is None else str(v)) for k, v in values.items()}
    return system.safe_substitute(vals), user.safe_substitute(vals)
