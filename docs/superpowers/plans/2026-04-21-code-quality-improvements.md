# Ingestion Service Code Quality Improvements Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** ingestion/ 서비스의 코드 품질을 C+ (5.3/10)에서 B+ (8.0/10)로 개선한다. SRP 준수, 표준 에러 계층, 타입 안전성, 마법 상수 제거가 핵심이다.

**Architecture:** constants.py 추출로 magic number 제거 → 커스텀 예외 계층 정의 → worker.py TypedDict 이벤트 타입 → BaseFetcher ABC 강화 → pipeline.py SRP 분리 순으로 진행한다. 각 태스크는 기존 동작을 변경하지 않으면서 코드 구조만 개선한다.

**Tech Stack:** Python 3.13+, Pydantic v2, mypy, ruff

> **실행 순서:** 이 플랜은 **보안 플랜 → 최적화 플랜** 완료 후 마지막으로 실행한다.
> 보안 플랜 Task 3이 `schemas.py`에 `WebhookEvent` 모델을 추가해야 이 플랜의 Task 3이 동작한다.

---

## File Map

| 파일 | 작업 |
|------|------|
| `ingestion/constants.py` | 신규 생성: 서비스 전역 상수 (QUAL-07) |
| `ingestion/exceptions.py` | 신규 생성: 커스텀 예외 계층 (QUAL-03) |
| `ingestion/worker.py` | 수정: 상수 사용, TypedDict 적용 (QUAL-07) |
| `ingestion/pipeline.py` | 수정: 상수 사용, 에러 처리 표준화 |
| `ingestion/fetchers/base.py` | 수정: ABC 메서드 추가 (QUAL-05) |
| `ingestion/fetchers/notion.py` | 수정: BaseFetcher 신규 메서드 구현 |
| `ingestion/fetchers/github.py` | 수정: BaseFetcher 신규 메서드 구현 |
| `ingestion/tests/unit/test_constants.py` | 신규 생성: 상수 존재 확인 테스트 |
| `ingestion/tests/unit/test_exceptions.py` | 신규 생성: 예외 계층 테스트 |
| `ingestion/tests/unit/test_fetcher_base.py` | 신규 생성: BaseFetcher ABC 테스트 |

---

## Task 1: constants.py — 마법 상수 중앙화 (QUAL-07)

**Files:**
- Create: `ingestion/constants.py`
- Modify: `ingestion/worker.py` — 인라인 상수 교체
- Modify: `ingestion/pipeline.py` — 인라인 상수 교체
- Create: `ingestion/tests/unit/test_constants.py`

현재 `DEBOUNCE_TTL = 300`, `STREAM_NAME = "knowledge_hub_events"` 등이 모듈 레벨에 흩어져 있다. constants.py로 중앙화한다.

- [ ] **Step 1: 테스트 작성 (RED)**

```python
# ingestion/tests/unit/test_constants.py
"""상수 모듈이 필요한 모든 상수를 정의하는지 검증."""


def test_stream_name_defined():
    from constants import STREAM_NAME
    assert isinstance(STREAM_NAME, str)
    assert len(STREAM_NAME) > 0


def test_consumer_group_defined():
    from constants import CONSUMER_GROUP
    assert isinstance(CONSUMER_GROUP, str)


def test_dlq_stream_defined():
    from constants import DLQ_STREAM
    assert isinstance(DLQ_STREAM, str)


def test_debounce_ttl_is_positive_int():
    from constants import DEBOUNCE_TTL_SECONDS
    assert isinstance(DEBOUNCE_TTL_SECONDS, int)
    assert DEBOUNCE_TTL_SECONDS > 0


def test_min_chunk_tokens_defined():
    from constants import MIN_CHUNK_TOKENS
    assert isinstance(MIN_CHUNK_TOKENS, int)
    assert MIN_CHUNK_TOKENS > 0


def test_embedding_dimension_is_1536():
    from constants import EMBEDDING_DIMENSION
    assert EMBEDDING_DIMENSION == 1536


def test_default_http_timeout_defined():
    from constants import DEFAULT_HTTP_TIMEOUT
    assert isinstance(DEFAULT_HTTP_TIMEOUT, (int, float))
    assert DEFAULT_HTTP_TIMEOUT > 0
```

- [ ] **Step 2: 테스트 실행 (FAIL)**

```bash
cd ingestion && python -m pytest tests/unit/test_constants.py -v
```
Expected: FAIL — constants 모듈 없음

- [ ] **Step 3: constants.py 생성**

```python
# ingestion/constants.py
"""ingestion 서비스 전역 상수.

모든 magic number는 여기에 정의한다.
값을 변경할 때는 이 파일만 수정한다.
"""

# ── Redis Streams ────────────────────────────────────────────────────────────
STREAM_NAME: str = "knowledge_hub_events"
CONSUMER_GROUP: str = "ingestion_group"
DLQ_STREAM: str = "knowledge_hub_events_dlq"
MAX_RETRY_COUNT: int = 3

# ── Debounce ─────────────────────────────────────────────────────────────────
DEBOUNCE_TTL_SECONDS: int = 300          # 5분 내 동일 doc_id 중복 처리 방지
DEBOUNCE_KEY_PREFIX: str = "debounce:"

# ── Chunking ─────────────────────────────────────────────────────────────────
MIN_CHUNK_TOKENS: int = 100              # 최소 청크 토큰 수
DEFAULT_MAX_TOKENS: int = 1_000         # 청크당 최대 토큰 수
DEFAULT_OVERLAP_RATIO: float = 0.2      # 청크 오버랩 비율

# ── Embedding ────────────────────────────────────────────────────────────────
DEFAULT_EMBED_BATCH_SIZE: int = 100     # 한 번에 임베딩할 청크 수
EMBEDDING_DIMENSION: int = 1_536        # text-embedding-3-small 차원

# ── API Rate Limits ───────────────────────────────────────────────────────────
NOTION_MAX_CONCURRENT: int = 3          # Notion API 최대 동시 요청
GITHUB_MAX_CONCURRENT: int = 10         # GitHub API 최대 동시 요청

# ── Timeouts ─────────────────────────────────────────────────────────────────
DEFAULT_HTTP_TIMEOUT: float = 30.0      # HTTP 클라이언트 기본 타임아웃 (초)
DB_STATEMENT_TIMEOUT_MS: int = 30_000  # DB 쿼리 타임아웃 (밀리초)

# ── Memory ───────────────────────────────────────────────────────────────────
MAX_DOCUMENT_SIZE_BYTES: int = 50 * 1024 * 1024  # 50MB
HASH_CACHE_MAX_SIZE: int = 10_000
HASH_CACHE_TTL_SECONDS: int = 300
```

- [ ] **Step 4: 테스트 실행 (PASS)**

```bash
cd ingestion && python -m pytest tests/unit/test_constants.py -v
```
Expected: 7 tests PASS

- [ ] **Step 5: worker.py에 상수 적용**

`ingestion/worker.py`에서 인라인 상수를 교체:

```python
# worker.py — 기존
DEBOUNCE_TTL = 300
STREAM_NAME = "knowledge_hub_events"
consumer_group = "ingestion_group"

# worker.py — 수정 후 (기존 변수 선언 삭제 후 import로 교체)
from constants import (
    DEBOUNCE_TTL_SECONDS as DEBOUNCE_TTL,
    STREAM_NAME,
    CONSUMER_GROUP as consumer_group,
    DLQ_STREAM,
)
```

- [ ] **Step 6: 기존 worker 테스트 확인**

```bash
cd ingestion && python -m pytest tests/unit/test_worker.py -v
```
Expected: 모든 기존 테스트 PASS

- [ ] **Step 7: 커밋**

```bash
git add ingestion/constants.py ingestion/worker.py ingestion/tests/unit/test_constants.py
git commit -m "quality: extract magic numbers to constants.py (QUAL-07)"
```

---

## Task 2: exceptions.py — 커스텀 예외 계층 (QUAL-03)

**Files:**
- Create: `ingestion/exceptions.py`
- Modify: `ingestion/pipeline.py` — 예외 계층 적용
- Modify: `ingestion/fetchers/base.py` — FetchError 사용
- Create: `ingestion/tests/unit/test_exceptions.py`

현재 `except Exception`이 남발되고 각 모듈이 독자적인 예외 처리 패턴을 사용한다. 공통 예외 계층을 정의하고 일관성을 확보한다.

- [ ] **Step 1: 테스트 작성 (RED)**

```python
# ingestion/tests/unit/test_exceptions.py


def test_fetch_error_is_ingestion_error():
    """FetchError는 IngestionError의 서브클래스."""
    from exceptions import FetchError, IngestionError
    assert issubclass(FetchError, IngestionError)


def test_chunking_error_is_ingestion_error():
    from exceptions import ChunkingError, IngestionError
    assert issubclass(ChunkingError, IngestionError)


def test_embedding_error_is_ingestion_error():
    from exceptions import EmbeddingError, IngestionError
    assert issubclass(EmbeddingError, IngestionError)


def test_storage_error_is_ingestion_error():
    from exceptions import StorageError, IngestionError
    assert issubclass(StorageError, IngestionError)


def test_tagging_error_is_ingestion_error():
    from exceptions import TaggingError, IngestionError
    assert issubclass(TaggingError, IngestionError)


def test_ingestion_error_is_exception():
    from exceptions import IngestionError
    assert issubclass(IngestionError, Exception)


def test_fetch_error_carries_message():
    """FetchError에 메시지와 doc_id 포함 가능."""
    from exceptions import FetchError
    err = FetchError("notion fetch failed", doc_id="notion_abc123")
    assert "notion fetch failed" in str(err)
    assert err.doc_id == "notion_abc123"


def test_fetch_error_without_doc_id():
    """doc_id 없이도 FetchError 생성 가능."""
    from exceptions import FetchError
    err = FetchError("github api timeout")
    assert err.doc_id is None
```

- [ ] **Step 2: 테스트 실행 (FAIL)**

```bash
cd ingestion && python -m pytest tests/unit/test_exceptions.py -v
```
Expected: FAIL — exceptions 모듈 없음

- [ ] **Step 3: exceptions.py 구현**

```python
# ingestion/exceptions.py
"""ingestion 서비스 커스텀 예외 계층.

모든 ingestion 관련 예외는 IngestionError를 상속한다.
이를 통해 일관된 except 절과 재시도 판단이 가능하다.
"""
from __future__ import annotations


class IngestionError(Exception):
    """ingestion 서비스 기반 예외."""


class FetchError(IngestionError):
    """외부 API에서 문서를 가져오는 데 실패."""

    def __init__(self, message: str, *, doc_id: str | None = None) -> None:
        super().__init__(message)
        self.doc_id = doc_id


class ChunkingError(IngestionError):
    """문서 청킹 처리 중 오류."""


class EmbeddingError(IngestionError):
    """임베딩 생성 중 오류."""


class TaggingError(IngestionError):
    """문서 태깅 중 오류. 파이프라인을 중단시키지 않는다."""


class StorageError(IngestionError):
    """DB 저장 중 오류."""


class ValidationError(IngestionError):
    """입력 데이터 검증 실패."""
```

- [ ] **Step 4: 테스트 실행 (PASS)**

```bash
cd ingestion && python -m pytest tests/unit/test_exceptions.py -v
```
Expected: 8 tests PASS

- [ ] **Step 5: pipeline.py에 예외 계층 적용**

`ingestion/pipeline.py`의 에러 처리 블록에서 `Exception` 대신 구체적 예외 사용:

```python
# pipeline.py
from exceptions import (
    IngestionError, FetchError, ChunkingError,
    EmbeddingError, StorageError,
)

# run() 메서드 내 예외 처리 표준화
try:
    doc = await fetcher.fetch(event)
except Exception as exc:
    raise FetchError(str(exc), doc_id=doc_id) from exc

try:
    chunks = self._chunk_fn(doc, ...)
except Exception as exc:
    raise ChunkingError(str(exc)) from exc

try:
    embedded = await self._embed_fn(chunks)
except Exception as exc:
    raise EmbeddingError(str(exc)) from exc

try:
    await self._store_fn(doc, embedded, tags, db)
except Exception as exc:
    raise StorageError(str(exc)) from exc
```

- [ ] **Step 6: 전체 unit 테스트 확인**

```bash
cd ingestion && python -m pytest tests/unit/ -v
```
Expected: 모든 테스트 PASS

- [ ] **Step 7: 커밋**

```bash
git add ingestion/exceptions.py ingestion/pipeline.py ingestion/tests/unit/test_exceptions.py
git commit -m "quality: add custom exception hierarchy for consistent error handling (QUAL-03)"
```

---

## Task 3: worker.py TypedDict 이벤트 타입 안전성 (QUAL-01 Python HIGH)

> **선행 조건:** 보안 플랜 Task 3 (WebhookEvent 모델 추가) 완료 후 실행 가능.
> `ingestion/schemas.py`에 `WebhookEvent` Pydantic 모델이 없으면 이 태스크가 실패한다.

**Files:**
- Modify: `ingestion/worker.py` — `_extract_doc_id` 시그니처 강화
- Modify: `ingestion/schemas.py` — 이미 Task 3 (security)에서 WebhookEvent 추가됨

보안 플랜에서 `WebhookEvent` Pydantic 모델을 추가했다. 여기서는 `_extract_doc_id` 함수가 `dict` 대신 `WebhookEvent`를 받도록 타입 시그니처를 갱신한다.

- [ ] **Step 1: 테스트 작성 (RED)**

```python
# ingestion/tests/unit/test_worker_types.py
import pytest
from schemas import WebhookEvent


def test_extract_doc_id_notion_uses_typed_event():
    """_extract_doc_id가 WebhookEvent를 인수로 받는다."""
    from worker import _extract_doc_id
    import inspect
    sig = inspect.signature(_extract_doc_id)
    params = list(sig.parameters.values())
    # 두 번째 파라미터(event)의 annotation이 WebhookEvent여야 함
    assert params[1].annotation is WebhookEvent or \
           "WebhookEvent" in str(params[1].annotation)


def test_extract_doc_id_notion_returns_notion_prefix():
    """Notion 이벤트의 doc_id는 'notion_' 접두사."""
    from worker import _extract_doc_id
    event = WebhookEvent(
        source="notion",
        payload={"data": {"id": "page-xyz"}},
        event_type="page_update",
    )
    doc_id = _extract_doc_id("notion", event)
    assert doc_id.startswith("notion_")
    assert "page-xyz" in doc_id


def test_extract_doc_id_github_returns_github_prefix():
    """GitHub 이벤트의 doc_id는 'github_issue_{id}' 형식 — 기존 DB 문서와 호환."""
    from worker import _extract_doc_id
    event = WebhookEvent(
        source="github",
        payload={"repository": {"full_name": "org/repo"}, "issue": {"id": 123456, "number": 42}},
        event_type="issues",
    )
    doc_id = _extract_doc_id("github", event)
    # 주의: 'id' (numeric)를 사용하며 'number'는 사용하지 않는다.
    # 형식을 바꾸면 기존 DB 레코드와 불일치 발생.
    assert doc_id == "github_issue_123456"
```

- [ ] **Step 2: 테스트 실행 (FAIL)**

```bash
cd ingestion && python -m pytest tests/unit/test_worker_types.py -v
```
Expected: FAIL — `_extract_doc_id`가 `dict`를 받음

- [ ] **Step 3: worker.py _extract_doc_id 시그니처 변경**

`ingestion/worker.py`에서 `_extract_doc_id` 함수 찾아서 수정:

```python
# worker.py — 기존
def _extract_doc_id(source: str, event: dict) -> str:
    payload = event["payload"]
    if source == "notion":
        return f"notion_{payload['data']['id']}"
    if source == "github":
        return f"github_issue_{payload['issue']['id']}"
    raise ValueError(f"Unknown source: {source!r}")

# worker.py — 수정 후 (타입 시그니처만 변경, 로직은 동일 유지)
from schemas import WebhookEvent


def _extract_doc_id(source: str, event: WebhookEvent) -> str:
    """WebhookEvent에서 문서 ID 추출.

    Args:
        source: 이벤트 소스 ("notion" | "github")
        event: 검증된 WebhookEvent 인스턴스

    Returns:
        소스별 고유 문서 ID

    Raises:
        KeyError: 페이로드에 필수 필드 누락 시
        ValueError: 알 수 없는 source 값 시
    """
    payload = event.payload
    if source == "notion":
        return f"notion_{payload['data']['id']}"
    if source == "github":
        # 주의: payload['issue']['id'] 사용 (숫자 ID).
        # 'number'(PR 번호)가 아닌 'id'(GitHub 내부 numeric ID)를 사용한다.
        # 형식 변경 시 기존 DB 레코드(doc_id="github_issue_*")와 불일치 발생.
        return f"github_issue_{payload['issue']['id']}"
    raise ValueError(f"Unknown source: {source!r}")
```

- [ ] **Step 4: 테스트 실행 (PASS)**

```bash
cd ingestion && python -m pytest tests/unit/test_worker_types.py -v
```
Expected: 3 tests PASS

- [ ] **Step 5: 기존 worker 테스트 확인**

```bash
cd ingestion && python -m pytest tests/unit/test_worker.py -v
```
Expected: 모든 기존 테스트 PASS

- [ ] **Step 6: 커밋**

```bash
git add ingestion/worker.py ingestion/tests/unit/test_worker_types.py
git commit -m "quality: add WebhookEvent type annotation to _extract_doc_id (QUAL Python-HIGH-01)"
```

---

## Task 4: BaseFetcher ABC 강화 — validate_event, get_doc_id 추가 (QUAL-05)

**Files:**
- Modify: `ingestion/fetchers/base.py` — 추상 메서드 추가
- Modify: `ingestion/fetchers/notion.py` — 구현 추가
- Modify: `ingestion/fetchers/github.py` — 구현 추가
- Create: `ingestion/tests/unit/test_fetcher_base.py`

현재 `BaseFetcher`는 `fetch()` 하나만 추상 메서드로 정의한다. `get_doc_id()`와 `validate_event()`를 ABC에 추가해 새 fetcher 구현 시 필수화한다.

- [ ] **Step 1: 테스트 작성 (RED)**

```python
# ingestion/tests/unit/test_fetcher_base.py
import pytest
import httpx
from abc import ABC


def test_base_fetcher_requires_get_doc_id():
    """get_doc_id()를 구현하지 않으면 인스턴스화 불가."""
    from fetchers.base import BaseFetcher
    from schemas import NormalizedDocument

    class IncompleteFetcher(BaseFetcher):
        async def fetch(self, event_payload: dict) -> NormalizedDocument:
            return None  # type: ignore

        def validate_event(self, payload: dict) -> bool:
            return True
        # get_doc_id 미구현

    with pytest.raises(TypeError):
        IncompleteFetcher(client=httpx.AsyncClient())


def test_base_fetcher_requires_validate_event():
    """validate_event()를 구현하지 않으면 인스턴스화 불가."""
    from fetchers.base import BaseFetcher
    from schemas import NormalizedDocument

    class IncompleteFetcher(BaseFetcher):
        async def fetch(self, event_payload: dict) -> NormalizedDocument:
            return None  # type: ignore

        def get_doc_id(self, payload: dict) -> str:
            return "doc-id"
        # validate_event 미구현

    with pytest.raises(TypeError):
        IncompleteFetcher(client=httpx.AsyncClient())


def test_notion_fetcher_implements_all_abstract_methods():
    """NotionFetcher가 모든 추상 메서드 구현."""
    from fetchers.notion import NotionFetcher
    # TypeError 없이 인스턴스화 가능하면 OK
    fetcher = NotionFetcher(client=httpx.AsyncClient())
    assert fetcher is not None


def test_github_fetcher_implements_all_abstract_methods():
    """GitHubFetcher가 모든 추상 메서드 구현."""
    from fetchers.github import GitHubFetcher
    fetcher = GitHubFetcher(client=httpx.AsyncClient())
    assert fetcher is not None


def test_notion_validate_event_returns_bool():
    """NotionFetcher.validate_event()가 bool 반환."""
    from fetchers.notion import NotionFetcher
    fetcher = NotionFetcher(client=httpx.AsyncClient())
    result = fetcher.validate_event({"data": {"id": "page-abc"}})
    assert isinstance(result, bool)
    assert result is True


def test_github_validate_event_rejects_empty():
    """GitHubFetcher.validate_event()가 빈 payload 거부."""
    from fetchers.github import GitHubFetcher
    fetcher = GitHubFetcher(client=httpx.AsyncClient())
    result = fetcher.validate_event({})
    assert result is False
```

- [ ] **Step 2: 테스트 실행 (FAIL)**

```bash
cd ingestion && python -m pytest tests/unit/test_fetcher_base.py -v
```
Expected: FAIL — `get_doc_id`, `validate_event` 추상 메서드 없음

- [ ] **Step 3: fetchers/base.py 수정**

```python
# ingestion/fetchers/base.py
from __future__ import annotations

from abc import ABC, abstractmethod

import httpx

from schemas import NormalizedDocument


class BaseFetcher(ABC):
    """외부 소스에서 문서를 가져오는 추상 기반 클래스.

    새로운 fetcher를 추가할 때는 이 클래스를 상속하고
    아래 세 가지 추상 메서드를 모두 구현해야 한다.
    """

    def __init__(self, client: httpx.AsyncClient) -> None:
        self._client = client

    @abstractmethod
    async def fetch(self, event_payload: dict) -> NormalizedDocument:
        """외부 소스에서 문서를 가져온다.

        Args:
            event_payload: Redis Streams에서 전달된 이벤트 페이로드

        Returns:
            정규화된 NormalizedDocument

        Raises:
            FetchError: 가져오기 실패 시
        """
        ...

    @abstractmethod
    def get_doc_id(self, event_payload: dict) -> str:
        """이벤트 페이로드에서 문서 ID를 추출한다.

        Args:
            event_payload: Redis Streams에서 전달된 이벤트 페이로드

        Returns:
            소스별 고유 문서 식별자
        """
        ...

    @abstractmethod
    def validate_event(self, event_payload: dict) -> bool:
        """이벤트 페이로드에 필수 필드가 있는지 검증한다.

        Args:
            event_payload: Redis Streams에서 전달된 이벤트 페이로드

        Returns:
            유효하면 True, 아니면 False
        """
        ...
```

- [ ] **Step 4: notion.py에 추상 메서드 구현 추가**

`ingestion/fetchers/notion.py`에 `get_doc_id`와 `validate_event` 추가:

```python
# fetchers/notion.py — 클래스 내부에 추가
def get_doc_id(self, event_payload: dict) -> str:
    """Notion 이벤트에서 doc_id 추출."""
    payload = event_payload.get("payload", event_payload)
    data = payload.get("data", {})
    page_id = data.get("id", "unknown")
    return f"notion_{page_id}"

def validate_event(self, event_payload: dict) -> bool:
    """Notion 이벤트 최소 구조 검증."""
    payload = event_payload.get("payload", event_payload)
    data = payload.get("data", {})
    return "id" in data
```

- [ ] **Step 5: github.py에 추상 메서드 구현 추가**

`ingestion/fetchers/github.py`에 `get_doc_id`와 `validate_event` 추가:

```python
# fetchers/github.py — 클래스 내부에 추가
def get_doc_id(self, event_payload: dict) -> str:
    """GitHub 이벤트에서 doc_id 추출.

    주의: issue['id'] (numeric ID)를 사용. 'number'(PR 번호)가 아님.
    worker.py의 _extract_doc_id와 동일한 형식을 유지한다.
    """
    payload = event_payload.get("payload", event_payload)
    issue_id = payload.get("issue", {}).get("id", 0)
    return f"github_issue_{issue_id}"

def validate_event(self, event_payload: dict) -> bool:
    """GitHub 이벤트 최소 구조 검증."""
    payload = event_payload.get("payload", event_payload)
    return (
        "repository" in payload
        and "full_name" in payload.get("repository", {})
        and "issue" in payload
        and "id" in payload.get("issue", {})
    )
```

- [ ] **Step 6: 테스트 실행 (PASS)**

```bash
cd ingestion && python -m pytest tests/unit/test_fetcher_base.py -v
```
Expected: 6 tests PASS

- [ ] **Step 7: 기존 fetcher 테스트 확인**

```bash
cd ingestion && python -m pytest tests/unit/test_notion_fetcher.py tests/unit/test_github_fetcher.py -v
```
Expected: 모든 기존 테스트 PASS

- [ ] **Step 8: 커밋**

```bash
git add ingestion/fetchers/base.py ingestion/fetchers/notion.py ingestion/fetchers/github.py ingestion/tests/unit/test_fetcher_base.py
git commit -m "quality: add get_doc_id, validate_event abstract methods to BaseFetcher (QUAL-05)"
```

---

## Task 5: mypy 타입 체킹 설정 + 타입 어노테이션 보완

**Files:**
- Modify: `pyproject.toml` — mypy 설정 추가
- Modify: `ingestion/pipeline.py` — 반환 타입, 파라미터 타입 추가
- Modify: `ingestion/worker.py` — 반환 타입 추가

- [ ] **Step 1: pyproject.toml에 mypy 설정 추가**

```toml
# pyproject.toml
[tool.mypy]
python_version = "3.13"
strict = false                  # 점진적 적용 — 전체 strict는 나중에
disallow_untyped_defs = true    # 함수에 타입 어노테이션 필수
ignore_missing_imports = true   # 서드파티 stub 없어도 허용
warn_return_any = true
warn_unused_ignores = true
exclude = ["tests/"]
```

- [ ] **Step 2: mypy 실행 (현재 상태 파악)**

```bash
cd ingestion && python -m mypy . --ignore-missing-imports 2>&1 | head -50
```

에러 목록 확인 후 주요 파일부터 수정.

- [ ] **Step 3: pipeline.py 주요 함수 타입 어노테이션 추가**

`ingestion/pipeline.py`에서 누락된 어노테이션 추가:

```python
# pipeline.py — 타입이 없는 함수들에 추가
from schemas import NormalizedDocument, PipelineResult

class Pipeline:
    async def run(
        self,
        fetcher: "BaseFetcher",
        event: dict,
    ) -> "PipelineResult":
        ...
```

- [ ] **Step 4: worker.py 주요 함수 타입 어노테이션 추가**

```python
# worker.py
from schemas import WebhookEvent


async def process(
    self,
    msg_id: bytes,
    fields: dict[bytes, bytes],
    redis: "Redis",  # type: ignore[name-defined]
) -> None:
    ...
```

- [ ] **Step 5: mypy 재실행**

```bash
cd ingestion && python -m mypy pipeline.py worker.py --ignore-missing-imports
```
Expected: 에러 감소 (0개가 목표이나, 점진적 개선 허용)

- [ ] **Step 6: 전체 unit 테스트 확인**

```bash
cd ingestion && python -m pytest tests/unit/ -v
```
Expected: 모든 테스트 PASS

- [ ] **Step 7: 커밋**

```bash
git add pyproject.toml ingestion/pipeline.py ingestion/worker.py
git commit -m "quality: add mypy config, type annotations to pipeline.py and worker.py"
```

---

## Task 6: tagger.py silent failure 개선 (Python MEDIUM-05)

**Files:**
- Modify: `ingestion/tagger.py` — 빈 TagResult 반환 대신 TaggingError 발생
- Modify: `ingestion/pipeline.py` — TaggingError graceful handling 유지

현재 tagger가 실패하면 빈 TagResult를 조용히 반환한다. 실패를 `TaggingError`로 명시하고 pipeline이 이를 경고로만 처리하도록 한다.

- [ ] **Step 1: 테스트 작성 (RED)**

```python
# ingestion/tests/unit/test_tagger.py 에 추가
@pytest.mark.asyncio
async def test_tagger_raises_tagging_error_on_json_failure(mocker):
    """JSON 파싱 실패 시 TaggingError 발생 (빈 결과 반환 아님)."""
    from tagger import tag
    from exceptions import TaggingError

    # Anthropic 클라이언트가 비정상 JSON 반환
    mocker.patch(
        "tagger._get_client",
        return_value=mocker.AsyncMock(
            messages=mocker.AsyncMock(
                create=mocker.AsyncMock(
                    return_value=mocker.MagicMock(
                        content=[mocker.MagicMock(text="not valid json!!!")]
                    )
                )
            )
        )
    )

    from datetime import datetime, timezone
    from schemas import NormalizedDocument
    doc = NormalizedDocument(
        doc_id="test-doc",
        source="notion",
        source_url="https://example.com",   # 'url' 아님
        title="Test",
        content_markdown="# Test content",
        author=None,
        created_at=datetime(2024, 1, 1, tzinfo=timezone.utc),
        updated_at=datetime(2024, 1, 1, tzinfo=timezone.utc),
        # 'metadata' 필드 없음 — extra_metadata가 default_factory=dict로 자동 초기화
    )

    with pytest.raises(TaggingError):
        await tag(doc)
```

- [ ] **Step 2: 테스트 실행 (FAIL)**

```bash
cd ingestion && python -m pytest tests/unit/test_tagger.py -v -k "tagging_error"
```
Expected: FAIL — tagger가 현재 빈 TagResult 반환

- [ ] **Step 3: tagger.py 수정**

`ingestion/tagger.py`에서 silent failure 부분 수정:

```python
# tagger.py
from exceptions import TaggingError

# 기존
except (json.JSONDecodeError, KeyError):
    logger.warning("Tagger JSON parse failed, returning empty TagResult. raw=%r", raw)
    return TagResult(tags=[], category=None)

# 수정 후
except (json.JSONDecodeError, KeyError) as exc:
    logger.warning("Tagger JSON parse failed. raw=%r error=%s", raw, exc)
    raise TaggingError(f"Failed to parse tagger response: {exc}") from exc
```

- [ ] **Step 4: pipeline.py에서 TaggingError graceful handling 유지**

`ingestion/pipeline.py`에서 기존의 graceful degradation 로직 확인/유지:

```python
# pipeline.py — TaggingError는 파이프라인을 중단시키지 않음
from exceptions import TaggingError

try:
    tags = await self._tag_fn(doc)
except TaggingError:
    logger.warning("Tagging failed for doc_id=%s, using empty tags", doc.doc_id)
    from schemas import TagResult
    tags = TagResult(tags=[], category=None)
```

- [ ] **Step 5: 테스트 실행 (PASS)**

```bash
cd ingestion && python -m pytest tests/unit/test_tagger.py -v
```
Expected: 모든 테스트 PASS (새 테스트 포함)

- [ ] **Step 6: 전체 unit 테스트 실행**

```bash
cd ingestion && python -m pytest tests/unit/ -v --tb=short
```
Expected: 모든 테스트 PASS

- [ ] **Step 7: 커밋**

```bash
git add ingestion/tagger.py ingestion/pipeline.py ingestion/tests/unit/test_tagger.py
git commit -m "quality: raise TaggingError instead of silent empty TagResult (QUAL Python-MEDIUM-05)"
```

---

## 검증

모든 태스크 완료 후:

```bash
cd ingestion

# 전체 단위 테스트
python -m pytest tests/unit/ -v --tb=short

# 타입 체킹
python -m mypy . --ignore-missing-imports

# 린팅
python -m ruff check .
```

Expected:
- 모든 단위 테스트 PASS
- mypy: 주요 파일 에러 없음
- ruff: 스타일 이슈 없음

## 코드 품질 체크리스트

- [ ] magic number가 constants.py에 정의됨
- [ ] 예외 계층이 exceptions.py에 통일됨
- [ ] BaseFetcher ABC에 `get_doc_id`, `validate_event` 추상 메서드 추가됨
- [ ] worker.py `_extract_doc_id`가 WebhookEvent 타입을 받음
- [ ] tagger.py가 silent failure 대신 TaggingError 발생
- [ ] mypy 설정 추가 및 주요 파일 어노테이션 완료
