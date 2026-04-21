# ingestion/worker.py
from __future__ import annotations

import json
import logging

import httpx
from pydantic import ValidationError
from redis.asyncio import Redis

from constants import DEBOUNCE_TTL_SECONDS, STREAM_NAME
from fetchers.base import BaseFetcher
from fetchers.github import GitHubFetcher
from fetchers.notion import NotionFetcher
from pipeline import Pipeline
from schemas import WebhookEvent

logger = logging.getLogger(__name__)


def _parse_event_safely(raw_data: bytes, msg_id: bytes) -> "WebhookEvent | None":
    """바이트에서 WebhookEvent를 안전하게 파싱.

    Returns:
        WebhookEvent 인스턴스, 파싱/검증 실패 시 None.
    """
    try:
        data = json.loads(raw_data)
    except (json.JSONDecodeError, TypeError, UnicodeDecodeError) as exc:
        logger.error(
            "Invalid JSON payload: msg_id=%s error=%s",
            msg_id.decode(errors="replace"), str(exc),
        )
        return None

    if not isinstance(data, dict):
        logger.error("Event is not a JSON object: msg_id=%s type=%s", msg_id, type(data))
        return None

    try:
        return WebhookEvent(**data)
    except ValidationError as exc:
        logger.error(
            "Event schema validation failed: msg_id=%s errors=%s",
            msg_id.decode(errors="replace"), exc.errors(),
        )
        return None


class Worker:
    def __init__(
        self,
        redis: Redis,
        pipeline: Pipeline,
        http_client: httpx.AsyncClient,
    ) -> None:
        self._redis = redis
        self._pipeline = pipeline
        self._http_client = http_client

    async def process(
        self,
        msg_id: bytes,
        fields: dict,
        consumer_group: str,
    ) -> None:
        event = _parse_event_safely(fields[b"data"], msg_id)
        if event is None:
            await self._redis.xack(STREAM_NAME, consumer_group, msg_id)
            return
        # 이후 코드에서 event.source, event.payload 로 접근

        doc_id = _extract_doc_id(event.source, event)

        # Debounce: SET NX EX — 원자적
        key = f"debounce:{doc_id}"
        acquired = await self._redis.set(key, 1, ex=DEBOUNCE_TTL_SECONDS, nx=True)

        if acquired is None:
            # DE-01: xack is called HERE for debounce skip (worker's responsibility)
            logger.info("Debounce skip: doc_id=%s", doc_id)
            await self._redis.xack(STREAM_NAME, consumer_group, msg_id)
            return

        fetcher = _select_fetcher(event.source, self._http_client)
        result = await self._pipeline.run(fetcher, event)
        # DE-01: xack for normal processing is done by main.py's polling_loop (NOT here)
        logger.info("Pipeline result: doc_id=%s status=%s", result.doc_id, result.status)


def _extract_doc_id(source: str, event: WebhookEvent) -> str:
    payload = event.payload
    if source == "notion":
        data = payload.get("data", {})
        doc_id = data.get("id")
        if not doc_id:
            raise ValueError("Notion payload missing 'data.id'")
        return f"notion_{doc_id}"
    if source == "github":
        issue = payload.get("issue", {})
        issue_id = issue.get("id")
        if not issue_id:
            raise ValueError("GitHub payload missing 'issue.id'")
        return f"github_issue_{issue_id}"
    raise ValueError(f"Unknown source: {source!r}")


def _select_fetcher(source: str, client: httpx.AsyncClient) -> BaseFetcher:
    if source == "notion":
        return NotionFetcher(client)
    if source == "github":
        return GitHubFetcher(client)
    raise ValueError(f"Unknown source: {source!r}")
