# Ingestion Service Security Fixes Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** ingestion/ 서비스의 12개 CRITICAL + 12개 HIGH 보안 이슈를 해결하여 프로덕션 배포 가능한 상태로 만든다.

**Architecture:** config.py의 자격증명 강화 → worker.py의 입력 검증 Pydantic 모델 추가 → 로그 sanitize 유틸리티 → Redis/DB 연결 보안 강화 순으로 진행한다. 각 태스크는 독립적으로 테스트 가능하며 기존 동작을 변경하지 않는다.

**Tech Stack:** Python 3.13+, Pydantic v2, pydantic-settings v2, SQLAlchemy 2.0 async, asyncpg, httpx

---

> **실행 순서:** 이 플랜을 **먼저** 실행한다 (Security → Optimization → Quality 순).
> - 최적화 플랜(`2026-04-21-performance-optimization.md`)은 이 플랜 완료 후 실행한다.
> - 품질 플랜(`2026-04-21-code-quality-improvements.md`) Task 3은 이 플랜의 Task 3(WebhookEvent 추가)이 완료된 이후에 실행 가능하다.

---

## File Map

| 파일 | 작업 |
|------|------|
| `ingestion/config.py` | 수정: DB/API 키 자격증명 강화, 환경변수 필수화, 형식 검증 추가 |
| `ingestion/models.py` | 수정: mutable default 수정 (SEC-02) |
| `ingestion/worker.py` | 수정: Pydantic WebhookEvent 입력 검증 추가 (SEC-03, SEC-04) |
| `ingestion/schemas.py` | 수정: WebhookEvent Pydantic 모델 추가 |
| `ingestion/pipeline.py` | 수정: 로그 sanitize 유틸리티 적용 (IMP-02) |
| `ingestion/database.py` | 수정: pool_pre_ping, pool_recycle, 타임아웃 추가 (SEC-19) |
| `ingestion/utils/log_sanitizer.py` | 신규 생성: 민감 정보 sanitize 유틸리티 |
| `ingestion/tests/unit/test_config.py` | 수정: 자격증명 검증 테스트 추가 |
| `ingestion/tests/unit/test_worker_security.py` | 신규 생성: 입력 검증 보안 테스트 |
| `ingestion/tests/unit/test_log_sanitizer.py` | 신규 생성: 로그 sanitize 테스트 |
| `.env.example` | 신규 생성: 환경변수 템플릿 |

---

## Task 1: .env.example 생성 및 config.py 환경변수 필수화 (SEC-01, SEC-05)

**Files:**
- Create: `.env.example`
- Modify: `ingestion/config.py`
- Test: `ingestion/tests/unit/test_config.py`

현재 `ingestion/config.py`에 `database_url: str = "postgresql+asyncpg://khub:khub_local@localhost:5432/knowledge_hub"` 기본값이 하드코딩되어 있다. 이 기본값을 제거하고 환경변수 누락 시 명확한 오류 메시지로 실패하도록 바꾼다.

- [ ] **Step 1: 테스트 작성 (RED)**

```python
# ingestion/tests/unit/test_config.py
import pytest
import os
from unittest.mock import patch


def test_config_fails_without_database_url():
    """DATABASE_URL 미설정 시 ValidationError 발생."""
    env = {k: v for k, v in os.environ.items()
           if k not in {"DATABASE_URL", "POSTGRES_DSN"}}
    with patch.dict(os.environ, env, clear=True):
        with pytest.raises(Exception, match="database_url"):
            from config import Settings
            Settings()


def test_config_fails_with_default_credentials():
    """기본 khub_local 패스워드로 시작 시 ValueError 발생."""
    with patch.dict(os.environ, {
        "DATABASE_URL": "postgresql+asyncpg://khub:khub_local@localhost:5432/knowledge_hub",
        "NOTION_API_KEY": "secret_abc123456789012345678901234567890",
        "GITHUB_TOKEN": "ghp_abcdefghijklmnopqrstuvwxyz123456789",
        "OPENAI_API_KEY": "sk-abcdefghijklmnopqrstuvwxyz123456789012345678901",
        "ANTHROPIC_API_KEY": "sk-ant-abcdefghijklmnopqrstuvwxyz123456789012345678901234567890123456789012345678901234567890123456",
    }):
        with pytest.raises(Exception, match="default credentials"):
            import importlib
            import config
            importlib.reload(config)
            config.Settings()


def test_config_accepts_valid_credentials():
    """유효한 환경변수로 Settings 로드 성공."""
    with patch.dict(os.environ, {
        "DATABASE_URL": "postgresql+asyncpg://app:securepass@db:5432/knowledge_hub",
        "NOTION_API_KEY": "secret_abc123456789012345678901234567890",
        "GITHUB_TOKEN": "ghp_abcdefghijklmnopqrstuvwxyz123456789",
        "OPENAI_API_KEY": "sk-abcdefghijklmnopqrstuvwxyz123456789012345678901",
        "ANTHROPIC_API_KEY": "sk-ant-abcdefghijklmnopqrstuvwxyz123456789012345678901234567890123456789012345678901234567890123456",
    }):
        import importlib
        import config
        importlib.reload(config)
        s = config.Settings()
        assert "securepass" in s.database_url


def test_api_key_placeholder_rejected():
    """placeholder 값 API 키 거부."""
    with patch.dict(os.environ, {
        "DATABASE_URL": "postgresql+asyncpg://app:securepass@db:5432/knowledge_hub",
        "NOTION_API_KEY": "your_api_key_here",
        "GITHUB_TOKEN": "ghp_abcdefghijklmnopqrstuvwxyz123456789",
        "OPENAI_API_KEY": "sk-abcdefghijklmnopqrstuvwxyz123456789012345678901",
        "ANTHROPIC_API_KEY": "sk-ant-abcdefghijklmnopqrstuvwxyz123456789012345678901234567890123456789012345678901234567890123456",
    }):
        with pytest.raises(Exception, match="placeholder"):
            import importlib
            import config
            importlib.reload(config)
            config.Settings()
```

- [ ] **Step 2: 테스트 실행 확인 (FAIL)**

```bash
cd ingestion && python -m pytest tests/unit/test_config.py -v
```
Expected: FAIL — 현재 config.py는 기본값 허용

- [ ] **Step 3: .env.example 생성**

```
# .env.example (프로젝트 루트)
# Database — asyncpg driver 필요
DATABASE_URL=postgresql+asyncpg://USER:PASSWORD@HOST:5432/knowledge_hub

# Redis — 인증 사용 시 :PASSWORD@ 포함
REDIS_URL=redis://:PASSWORD@localhost:6379/0

# API Keys
NOTION_API_KEY=secret_XXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXX
GITHUB_TOKEN=ghp_XXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXX
OPENAI_API_KEY=sk-XXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXX
ANTHROPIC_API_KEY=sk-ant-XXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXX

# Optional tuning
ENVIRONMENT=development
DB_POOL_SIZE=5
DB_MAX_OVERFLOW=10
PROCESS_CONCURRENCY=5
```

- [ ] **Step 4: config.py 수정**

현재 `ingestion/config.py` 전체를 아래로 교체한다:

```python
# ingestion/config.py
from __future__ import annotations

import socket

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env")

    # ── Database ──────────────────────────────────────────────────────────────
    # 기본값 없음 — 반드시 환경변수로 제공
    database_url: str = Field(..., description="PostgreSQL connection URL with asyncpg driver")
    db_pool_size: int = Field(default=5, ge=1, le=50)
    db_max_overflow: int = Field(default=10, ge=0, le=100)

    # ── Redis ─────────────────────────────────────────────────────────────────
    redis_url: str = Field(
        default="redis://localhost:6379",
        description="Redis connection URL (include :password@ if auth required)",
    )
    consumer_name: str = Field(default_factory=socket.gethostname)

    # ── Notion ────────────────────────────────────────────────────────────────
    notion_api_key: str = Field(..., description="Notion API key")
    notion_api_base: str = "https://api.notion.com/v1"

    # ── GitHub ────────────────────────────────────────────────────────────────
    github_token: str = Field(..., description="GitHub personal access token")
    github_api_base: str = "https://api.github.com"

    # ── OpenAI ────────────────────────────────────────────────────────────────
    openai_api_key: str = Field(..., description="OpenAI API key")
    openai_embedding_model: str = "text-embedding-3-small"

    # ── Anthropic ─────────────────────────────────────────────────────────────
    anthropic_api_key: str = Field(..., description="Anthropic API key")
    anthropic_model: str = "claude-sonnet-4-6"

    # ── Tuning ────────────────────────────────────────────────────────────────
    embedding_dimension: int = 1536
    embed_batch_size: int = 100
    tagger_max_tokens: int = 2000
    process_concurrency: int = 5

    # ── Validators ────────────────────────────────────────────────────────────
    @field_validator("database_url")
    @classmethod
    def reject_default_credentials(cls, v: str) -> str:
        if "khub_local" in v or "khub:khub" in v:
            raise ValueError(
                "DATABASE_URL contains default credentials. "
                "Set a secure password in DATABASE_URL environment variable."
            )
        return v

    @field_validator("notion_api_key", "github_token", "openai_api_key", "anthropic_api_key")
    @classmethod
    def reject_placeholder_keys(cls, v: str, info) -> str:
        placeholders = [
            "your_api_key_here", "your_token_here", "changeme",
            "placeholder", "example_key", "xxxxxxxxx",
        ]
        v_lower = v.lower()
        for placeholder in placeholders:
            if placeholder in v_lower:
                raise ValueError(
                    f"{info.field_name} appears to be a placeholder. "
                    "Set a real value in environment or .env file."
                )
        return v


settings = Settings()
```

- [ ] **Step 5: 테스트 실행 (PASS)**

```bash
cd ingestion && python -m pytest tests/unit/test_config.py -v
```
Expected: 4 tests PASS

- [ ] **Step 6: 커밋**

```bash
git add ingestion/config.py ingestion/tests/unit/test_config.py .env.example
git commit -m "security: remove hardcoded DB credentials, enforce env vars (SEC-01, SEC-05)"
```

---

## Task 2: models.py mutable default 수정 (SEC-02)

**Files:**
- Modify: `ingestion/models.py`
- Test: `ingestion/tests/unit/test_models.py`

현재 `ingestion/models.py`에 `metadata_ = Column("metadata", JSON, default={})` 로 mutable default dict가 있다. SQLAlchemy가 인스턴스 간에 이 dict를 공유할 수 있어 데이터 오염이 발생한다.

- [ ] **Step 1: 테스트 작성 (RED)**

```python
# ingestion/tests/unit/test_models.py 에 추가
def test_document_metadata_not_shared():
    """두 Document 인스턴스가 metadata_ dict를 공유하지 않는다."""
    from models import Document
    doc1 = Document()
    doc2 = Document()
    if doc1.metadata_ is not None:
        assert doc1.metadata_ is not doc2.metadata_
```

- [ ] **Step 2: 테스트 실행 (FAIL 또는 확인)**

```bash
cd ingestion && python -m pytest tests/unit/test_models.py -v -k "metadata_not_shared"
```

- [ ] **Step 3: models.py 수정**

`ingestion/models.py`에서 `metadata_` 컬럼 정의를 찾아서:

```python
# 수정 전 (현재 코드)
metadata_ = Column("metadata", JSON, default={})

# 수정 후
metadata_ = Column("metadata", JSON, default=lambda: {})
```

- [ ] **Step 4: 테스트 실행 (PASS)**

```bash
cd ingestion && python -m pytest tests/unit/test_models.py -v
```

- [ ] **Step 5: 커밋**

```bash
git add ingestion/models.py ingestion/tests/unit/test_models.py
git commit -m "security: fix mutable default dict in Document.metadata_ (SEC-02)"
```

---

## Task 3: WebhookEvent Pydantic 모델 + 안전한 JSON 파싱 (SEC-03, SEC-04, IMP-01)

**Files:**
- Modify: `ingestion/schemas.py` — WebhookEvent Pydantic 모델 추가
- Modify: `ingestion/worker.py` — 파싱/검증 로직 교체
- Create: `ingestion/tests/unit/test_worker_security.py`

> **주의:** Quality 플랜 Task 3은 이 Task 완료 후 실행 가능하다 (WebhookEvent 클래스가 여기서 추가되기 때문).

현재 `ingestion/worker.py`의 `process()` 메서드:
```python
# worker.py:38-39 (현재 코드)
event = json.loads(fields[b"data"])   # JSON 오류 미처리
source = event["source"]              # KeyError 위험
```

- [ ] **Step 1: 테스트 작성 (RED)**

```python
# ingestion/tests/unit/test_worker_security.py
import json
import pytest
from schemas import WebhookEvent


def test_webhook_event_rejects_missing_source():
    """source 필드 누락 시 ValidationError."""
    from pydantic import ValidationError
    with pytest.raises(ValidationError):
        WebhookEvent(**{"payload": {}, "event_type": "update"})


def test_webhook_event_rejects_invalid_source():
    """허용되지 않는 source 값 거부."""
    from pydantic import ValidationError
    with pytest.raises(ValidationError):
        WebhookEvent(source="slack", payload={}, event_type="update")


def test_webhook_event_accepts_notion():
    """유효한 Notion 이벤트 파싱 성공."""
    event = WebhookEvent(
        source="notion",
        payload={"data": {"id": "abc-123"}},
        event_type="page_update",
    )
    assert event.source == "notion"
    assert event.payload["data"]["id"] == "abc-123"


def test_webhook_event_accepts_github():
    """유효한 GitHub 이벤트 파싱 성공."""
    event = WebhookEvent(
        source="github",
        payload={"repository": {"full_name": "org/repo"}, "issue": {"id": 999}},
        event_type="issues",
    )
    assert event.source == "github"


def test_parse_event_safely_returns_none_on_invalid_json():
    """손상된 JSON 바이트를 받으면 None 반환, 예외 전파 없음."""
    from worker import _parse_event_safely
    result = _parse_event_safely(b"{invalid json", b"msg-001")
    assert result is None


def test_parse_event_safely_returns_none_on_missing_source():
    """source 필드 없는 JSON을 받으면 None 반환."""
    from worker import _parse_event_safely
    raw = json.dumps({"payload": {}, "event_type": "update"}).encode()
    result = _parse_event_safely(raw, b"msg-002")
    assert result is None


def test_parse_event_safely_returns_event_on_valid_data():
    """유효한 JSON+스키마를 받으면 WebhookEvent 반환."""
    from worker import _parse_event_safely
    raw = json.dumps({
        "source": "notion",
        "payload": {"data": {"id": "page-abc"}},
        "event_type": "page_update",
    }).encode()
    result = _parse_event_safely(raw, b"msg-003")
    assert result is not None
    assert result.source == "notion"
```

- [ ] **Step 2: 테스트 실행 (FAIL)**

```bash
cd ingestion && python -m pytest tests/unit/test_worker_security.py -v
```
Expected: FAIL — `WebhookEvent` 클래스 없음, `_parse_event_safely` 함수 없음

- [ ] **Step 3: schemas.py에 WebhookEvent 추가**

`ingestion/schemas.py` 파일 맨 아래에 추가한다 (기존 dataclass 정의는 그대로 유지):

```python
# ingestion/schemas.py 하단에 추가
from typing import Literal
from pydantic import BaseModel, Field


class WebhookEvent(BaseModel):
    """Redis Streams로 전달되는 webhook 이벤트 스키마."""

    source: Literal["notion", "github"] = Field(
        ..., description="이벤트 발생 소스"
    )
    payload: dict = Field(..., description="소스별 원본 페이로드")
    event_type: str | None = Field(default=None, description="이벤트 종류")
    doc_id: str | None = Field(default=None, description="사전 계산된 문서 ID")
```

- [ ] **Step 4: worker.py에 _parse_event_safely 추가**

`ingestion/worker.py` 상단 import 블록에 추가:

```python
# worker.py 상단 import 추가
from pydantic import ValidationError

from schemas import WebhookEvent
```

`ingestion/worker.py`에 함수 추가 (기존 클래스 정의 위):

```python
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
```

`process()` 메서드에서 기존 파싱 부분 교체:

```python
# 현재 코드 (worker.py:38-39)
event = json.loads(fields[b"data"])
source = event["source"]

# 수정 후
event = _parse_event_safely(fields[b"data"], msg_id)
if event is None:
    await self._redis.xack(STREAM_NAME, consumer_group, msg_id)
    return
# 이후 코드에서 event.source, event.payload 로 접근
```

- [ ] **Step 5: 테스트 실행 (PASS)**

```bash
cd ingestion && python -m pytest tests/unit/test_worker_security.py -v
```
Expected: 7 tests PASS

- [ ] **Step 6: 기존 worker 테스트가 깨지지 않는지 확인**

```bash
cd ingestion && python -m pytest tests/unit/test_worker.py -v
```
Expected: 기존 테스트 모두 PASS

- [ ] **Step 7: 커밋**

```bash
git add ingestion/schemas.py ingestion/worker.py ingestion/tests/unit/test_worker_security.py
git commit -m "security: add Pydantic WebhookEvent validation, safe JSON parsing (SEC-03, SEC-04, IMP-01)"
```

---

## Task 4: 로그 민감 정보 sanitize 유틸리티 (IMP-02)

**Files:**
- Create: `ingestion/utils/__init__.py`
- Create: `ingestion/utils/log_sanitizer.py`
- Modify: `ingestion/pipeline.py` — logger.exception() 호출부에 적용
- Create: `ingestion/tests/unit/test_log_sanitizer.py`

현재 `ingestion/pipeline.py` line 109-111:
```python
# 현재 코드
except Exception as exc:
    logger.exception("Pipeline error for doc_id=%s", doc_id)
    result = PipelineResult(doc_id=doc_id, status="error", error=str(exc))
```
`str(exc)`에 API 키, 토큰 등 민감 정보가 포함될 수 있다.

- [ ] **Step 1: 테스트 작성 (RED)**

```python
# ingestion/tests/unit/test_log_sanitizer.py
import pytest
from utils.log_sanitizer import sanitize_error_message


def test_sanitize_removes_api_key():
    """에러 메시지에서 api_key 값을 REDACTED로 교체."""
    msg = "Request failed: api_key=sk-abc123secretvalue timeout=30"
    result = sanitize_error_message(msg)
    assert "sk-abc123secretvalue" not in result
    assert "REDACTED" in result


def test_sanitize_removes_token():
    """에러 메시지에서 token 값을 REDACTED로 교체."""
    msg = "Auth error: token=ghp_mysecrettoken123 for repo org/repo"
    result = sanitize_error_message(msg)
    assert "ghp_mysecrettoken123" not in result
    assert "REDACTED" in result


def test_sanitize_removes_secret():
    """에러 메시지에서 secret 값을 REDACTED로 교체."""
    msg = "Webhook validation: secret=mysecretvalue123 mismatch"
    result = sanitize_error_message(msg)
    assert "mysecretvalue123" not in result


def test_sanitize_keeps_non_sensitive_content():
    """민감하지 않은 내용은 유지."""
    msg = "Connection timeout: host=db.example.com port=5432 after 30s"
    result = sanitize_error_message(msg)
    assert "db.example.com" in result
    assert "timeout" in result


def test_sanitize_handles_empty_string():
    """빈 문자열 처리."""
    assert sanitize_error_message("") == ""


def test_sanitize_handles_exception_object():
    """Exception 객체도 처리."""
    exc = ValueError("api_key=sk-secretvalue123 is invalid")
    result = sanitize_error_message(exc)
    assert "sk-secretvalue123" not in result
    assert "REDACTED" in result
```

- [ ] **Step 2: 테스트 실행 (FAIL)**

```bash
cd ingestion && python -m pytest tests/unit/test_log_sanitizer.py -v
```
Expected: FAIL — 모듈 없음

- [ ] **Step 3: utils 모듈 생성**

```bash
mkdir -p ingestion/utils
touch ingestion/utils/__init__.py
```

- [ ] **Step 4: log_sanitizer.py 구현**

```python
# ingestion/utils/log_sanitizer.py
"""민감한 정보가 로그에 노출되는 것을 방지하는 유틸리티."""
from __future__ import annotations

import re

_SENSITIVE_PATTERNS = [
    re.compile(r"(api_key\s*[=:]\s*)\S+", re.IGNORECASE),
    re.compile(r"(token\s*[=:]\s*)\S+", re.IGNORECASE),
    re.compile(r"(secret\s*[=:]\s*)\S+", re.IGNORECASE),
    re.compile(r"(password\s*[=:]\s*)\S+", re.IGNORECASE),
    re.compile(r"(Authorization\s*[=:]\s*)\S+", re.IGNORECASE),
    re.compile(r"(Bearer\s+)\S+", re.IGNORECASE),
]


def sanitize_error_message(error: Exception | str) -> str:
    """에러 메시지에서 민감한 값을 REDACTED로 치환.

    Args:
        error: Exception 객체 또는 문자열 메시지.

    Returns:
        민감한 정보가 제거된 문자열.
    """
    message = str(error)
    for pattern in _SENSITIVE_PATTERNS:
        message = pattern.sub(r"\g<1>***REDACTED***", message)
    return message
```

- [ ] **Step 5: 테스트 실행 (PASS)**

```bash
cd ingestion && python -m pytest tests/unit/test_log_sanitizer.py -v
```
Expected: 6 tests PASS

- [ ] **Step 6: pipeline.py에 sanitize 적용**

`ingestion/pipeline.py` 상단 import에 추가:
```python
from utils.log_sanitizer import sanitize_error_message
```

`ingestion/pipeline.py` line 109-111 수정:

```python
# 수정 전 (현재 코드, pipeline.py:109-111)
except Exception as exc:
    logger.exception("Pipeline error for doc_id=%s", doc_id)
    result = PipelineResult(doc_id=doc_id, status="error", error=str(exc))

# 수정 후
except Exception as exc:
    safe_msg = sanitize_error_message(exc)
    logger.error("Pipeline error for doc_id=%s: %s", doc_id, safe_msg)
    result = PipelineResult(doc_id=doc_id, status="error", error=safe_msg)
```

- [ ] **Step 7: 전체 unit 테스트 실행**

```bash
cd ingestion && python -m pytest tests/unit/ -v
```
Expected: 모든 테스트 PASS

- [ ] **Step 8: 커밋**

```bash
git add ingestion/utils/ ingestion/pipeline.py ingestion/tests/unit/test_log_sanitizer.py
git commit -m "security: add log sanitizer to prevent sensitive data leak (IMP-02)"
```

---

## Task 5: DB 연결 보안 강화 (SEC-19)

**Files:**
- Modify: `ingestion/database.py` — `pool_pre_ping=True`, `pool_recycle`, 타임아웃 추가

> **참고:** `ingestion/main.py`는 이미 `Redis.from_url(settings.redis_url, decode_responses=False)`를 사용한다.
> Redis 인증은 프로덕션 환경의 `.env`에 `REDIS_URL=redis://:PASSWORD@host:6379/0` 형식으로 설정하는 것으로 충분하며, 코드 변경이 필요 없다.

현재 `ingestion/database.py`:
```python
engine = create_async_engine(
    settings.database_url,
    echo=False,
    pool_size=settings.db_pool_size,
    max_overflow=settings.db_max_overflow,
)
```
`pool_pre_ping`이 없으면 stale connection을 감지하지 못해 프로덕션에서 연결 오류가 발생한다.

- [ ] **Step 1: 테스트 작성 (RED)**

```python
# ingestion/tests/unit/test_database_config.py
def test_engine_has_pool_pre_ping():
    """DB 엔진에 pool_pre_ping=True 설정 확인."""
    import importlib
    import database
    importlib.reload(database)
    assert database.engine.pool._pre_ping is True


def test_engine_has_pool_recycle():
    """pool_recycle이 양수 값으로 설정 확인."""
    import importlib
    import database
    importlib.reload(database)
    assert database.engine.pool._recycle > 0
```

- [ ] **Step 2: 테스트 실행 (FAIL)**

```bash
cd ingestion && python -m pytest tests/unit/test_database_config.py -v
```

- [ ] **Step 3: database.py 수정**

현재 `ingestion/database.py` 전체를 아래로 교체한다:

```python
# ingestion/database.py
from contextlib import asynccontextmanager

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from config import settings

engine = create_async_engine(
    settings.database_url,
    echo=False,
    pool_size=settings.db_pool_size,
    max_overflow=settings.db_max_overflow,
    pool_pre_ping=True,           # stale connection 감지
    pool_recycle=3600,            # 1시간마다 연결 재생성
    pool_timeout=30,              # 연결 대기 최대 30초
    connect_args={
        "server_settings": {
            "application_name": "ingestion_service",
            "statement_timeout": "30000",               # 쿼리 30초 제한
            "idle_in_transaction_session_timeout": "60000",  # 트랜잭션 유휴 1분 제한
        },
    },
)

async_session_factory = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)


@asynccontextmanager
async def get_session():
    async with async_session_factory() as session:
        async with session.begin():
            yield session
```

- [ ] **Step 4: 테스트 실행 (PASS)**

```bash
cd ingestion && python -m pytest tests/unit/test_database_config.py -v
```

- [ ] **Step 5: 전체 테스트 실행**

```bash
cd ingestion && python -m pytest tests/unit/ -v
```
Expected: 모든 테스트 PASS

- [ ] **Step 6: 커밋**

```bash
git add ingestion/database.py ingestion/tests/unit/test_database_config.py
git commit -m "security: enable pool_pre_ping, pool_recycle, DB statement timeouts (SEC-19)"
```

---

## Task 6: 보안 도구 pyproject.toml 추가

**Files:**
- Modify: `pyproject.toml` — bandit, ruff 개발 의존성 추가

- [ ] **Step 1: pyproject.toml에 도구 추가**

```toml
[dependency-groups]
dev = [
    "pytest>=8.0",
    "pytest-asyncio>=0.23",
    "pytest-env>=1.1",
    "bandit[toml]>=1.7",
    "ruff>=0.4",
]

[tool.bandit]
skips = ["B101"]  # assert 허용 (테스트 코드)
exclude_dirs = ["tests"]

[tool.ruff.lint]
select = ["E", "F", "S"]  # S = flake8-bandit 보안 규칙
```

- [ ] **Step 2: bandit 스캔 실행 및 결과 확인**

```bash
cd ingestion && bandit -r . -x tests/ --severity-level medium
```
Expected: SEC-01~05 이슈 없음 (이미 수정됨)

- [ ] **Step 3: 커밋**

```bash
git add pyproject.toml
git commit -m "chore: add bandit, ruff security linting tools"
```

---

## 검증

모든 태스크 완료 후 전체 테스트 실행:

```bash
cd ingestion
python -m pytest tests/unit/ -v --tb=short
bandit -r . -x tests/ --severity-level medium
```

Expected:
- 모든 단위 테스트 PASS
- bandit CRITICAL/HIGH 이슈 0건

---

## 보안 체크리스트

- [ ] 소스 코드에 하드코딩된 자격증명 없음
- [ ] 모든 API 키가 환경변수에서 로드됨
- [ ] Redis 인증 URL 지원 (REDIS_URL 환경변수로 설정)
- [ ] DB 연결 pool_pre_ping 활성화
- [ ] 모든 webhook 이벤트에 Pydantic 검증 적용
- [ ] 로그에 민감 정보 노출 없음
