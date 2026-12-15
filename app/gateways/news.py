"""Read-only client for news-signals' REST API (used by the backfill safety net)."""

from __future__ import annotations

from datetime import datetime
from typing import Any

import httpx


class NewsSignalsClient:
    def __init__(self, base_url: str, timeout: float = 20.0, client: httpx.AsyncClient | None = None) -> None:
        self._client = client or httpx.AsyncClient(base_url=base_url.rstrip("/"), timeout=timeout)

    async def aclose(self) -> None:
        await self._client.aclose()

    async def articles_since(self, since: datetime, max_pages: int = 20) -> list[dict[str, Any]]:
        """Articles ingested at/after `since`, newest first, following the cursor."""
        items: list[dict[str, Any]] = []
        cursor: str | None = None
        for _ in range(max_pages):
            params: dict[str, Any] = {"since": since.isoformat(), "since_field": "ingested_at", "limit": 500}
            if cursor:
                params["cursor"] = cursor
            resp = await self._client.get("/articles/latest", params=params)
            resp.raise_for_status()
            page = resp.json()
            items += page.get("items", [])
            cursor = page.get("next_cursor")
            if not cursor:
                break
        return items


def article_to_alert_payload(article: dict[str, Any], sentiment_threshold: float) -> dict[str, Any] | None:
    """Rebuild the alert news-signals would have published, or None if it would not have alerted.

    Mirrors news-signals `should_alert` + `build_alert_payload`.
    """
    meta = article.get("trading_metadata") or {}
    if meta.get("historical") or not article.get("tickers"):
        return None
    sentiment = article.get("sentiment_score")
    if not (meta.get("is_breaking") or (sentiment is not None and abs(sentiment) >= sentiment_threshold)):
        return None
    return {
        "type": "news_signal",
        "article_id": article["id"],
        "cluster_id": article.get("cluster_id"),
        "is_first_report": bool(meta.get("is_first_report")),
        "is_breaking": bool(meta.get("is_breaking")),
        "event_type": meta.get("event_type"),
        "urgency_score": meta.get("urgency_score"),
        "impact_horizon": meta.get("impact_horizon"),
        "tickers": article.get("tickers") or [],
        "topics": article.get("topics") or [],
        "sentiment_score": sentiment,
        "published_at": article.get("published_at"),
        "ingested_at": article.get("ingested_at"),
        "title": article.get("title"),
        "source_name": article.get("source_name"),
        "url": article.get("canonical_url"),
    }
