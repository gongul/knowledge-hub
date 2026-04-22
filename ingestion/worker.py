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
    """Redis Streams의 바이트 데이터에서 WebhookEvent를 안전하게 파싱.

    Args:
        raw_data: Redis Streams에서 수신한 원시 바이트 데이터 (JSON 직렬화됨)
        msg_id: Redis 메시지 ID (로깅용)

    Returns:
        WebhookEvent 인스턴스, 파싱/검증 실패 시 None.

    Notes:
        - JSON 디코딩 실패 시 None 반환 후 에러 로그 기록
        - 딕셔너리 타입 검증 실패 시 None 반환 후 에러 로그 기록
        - Pydantic 검증 실패 시 None 반환 후 ValidationError 로그 기록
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
    """Redis Streams에서 webhook 이벤트를 소비하고 처리하는 워커.

    데운싱 로직을 적용하고, 파이프라인을 통해 데이터를 수집/처리합니다.
    """

    def __init__(
        self,
        redis: Redis,
        pipeline: Pipeline,
        http_client: httpx.AsyncClient,
    ) -> None:
        """워커 인스턴스 초기화.

        Args:
            redis: Redis async 클라이언트 (데운싱 및 메시지 ACK용)
            pipeline: 처리 파이프라인 (fetch → chunk → embed → store)
            http_client: HTTP 클라이언트 (fetcher에서 사용)
        """
        self._redis = redis
        self._pipeline = pipeline
        self._http_client = http_client

    async def process(
        self,
        msg_id: bytes,
        fields: dict,
        consumer_group: str,
    ) -> None:
        """Redis Streams 메시지를 처리.

        Args:
            msg_id: Redis 메시지 ID
            fields: 메시지 필드 딕셔너리 (b"data" 키에 JSON 직렬화된 이벤트 포함)
            consumer_group: 소비자 그룹 이름 (ACK용)

        Notes:
            - 파싱 실패 시 즉시 ACK 후 종료
            - 데운싱 체크: 5분 내 동일 doc_id 처리 건너뛰기
            - 정상 처리 시 파이프라인 실행 (ACK는 메인 루프에서 담당)
        """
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
        result = await self._pipeline.run(fetcher, event.model_dump())
        # DE-01: xack for normal processing is done by main.py's polling_loop (NOT here)
        logger.info("Pipeline result: doc_id=%s status=%s", result.doc_id, result.status)


def _extract_doc_id(source: str, event: WebhookEvent) -> str:
    """이벤트 페이로드에서 doc_id 추출.

    Args:
        source: 이벤트 소스 ("notion" 또는 "github")
        event: WebhookEvent 인스턴스 (source 필드와 payload 딕셔너리 포함)

    Returns:
        소스별 접두사가 붙은 doc_id 문자열:
        - Notion: "notion_{page_id}" 형식
        - GitHub: "github_issue_{issue_id}" 형식

    Raises:
        ValueError: 필수 필드가 누락되었거나 알 수 없는 소스인 경우

    Examples:
        >>> event = WebhookEvent(
        ...     source="notion",
        ...     payload={"data": {"id": "abc-123"}},
        ...     event_type="page.updated"
        ... )
        >>> _extract_doc_id("notion", event)
        'notion_abc-123'
    """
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
    """소스별 적절한 Fetcher 구현을 선택.

    Args:
        source: 이벤트 소스 ("notion" 또는 "github")
        client: HTTP 비동기 클라이언트

    Returns:
        소스에 해당하는 Fetcher 인스턴스

    Raises:
        ValueError: 알 수 없는 소스가 전달된 경우

    Examples:
        >>> from fetchers.notion import NotionFetcher
        >>> fetcher = _select_fetcher("notion", http_client)
        >>> isinstance(fetcher, NotionFetcher)
        True
    """
    if source == "notion":
        return NotionFetcher(client)
    if source == "github":
        return GitHubFetcher(client)
    raise ValueError(f"Unknown source: {source!r}")
