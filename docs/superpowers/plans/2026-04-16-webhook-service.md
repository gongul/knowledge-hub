# Webhook 서비스 구현 계획

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Notion/GitHub Webhook 이벤트를 수신해 서명 검증·이벤트 필터링 후 Redis Streams에 발행하는 FastAPI 서비스를 `webhook/` 디렉토리에 구현한다.

**Architecture:** 5개의 단일 책임 모듈(config, validators, filters, publishers, router)과 FastAPI lifespan으로 Redis 연결을 관리하는 main.py로 구성. DB 접근 없음, 3초 이내 응답 보장.

**Tech Stack:** Python 3.13+, FastAPI, pydantic-settings v2, redis[hiredis]>=5.0, pytest, pytest-asyncio

---

## 파일 맵

| 파일 | 역할 |
|------|------|
| `webhook/config.py` | pydantic-settings v2 환경변수 관리 |
| `webhook/validators.py` | HMAC-SHA256 서명 검증 |
| `webhook/filters.py` | 이벤트 필터링 (Notion property-only 판단, GitHub 허용 이벤트 목록) |
| `webhook/publishers.py` | Redis Streams xadd 발행 |
| `webhook/router.py` | FastAPI 라우터: POST /webhooks/notion, POST /webhooks/github |
| `webhook/main.py` | FastAPI 앱 + lifespan (Redis 연결 관리) |
| `webhook/requirements.txt` | 서비스 의존성 |
| `webhook/Dockerfile` | 컨테이너 이미지 |
| `tests/test_webhook/conftest.py` | 테스트 픽스처 및 PYTHONPATH 설정 |
| `tests/test_webhook/test_validators.py` | 서명 검증 유닛 테스트 |
| `tests/test_webhook/test_filters.py` | 이벤트 필터 유닛 테스트 |
| `tests/test_webhook/test_publishers.py` | Redis 발행 유닛 테스트 |
| `tests/test_webhook/test_router.py` | 엔드포인트 통합 테스트 |

---

## Task 1: 프로젝트 스캐폴드

**Files:**
- Create: `webhook/requirements.txt`
- Create: `webhook/Dockerfile`
- Create: `webhook/config.py`
- Create: `pyproject.toml`
- Create: `tests/__init__.py`
- Create: `tests/test_webhook/__init__.py`
- Create: `tests/test_webhook/conftest.py`

- [ ] **Step 1: webhook/requirements.txt 생성**

```
fastapi>=0.110
uvicorn[standard]>=0.27
redis[hiredis]>=5.0
pydantic-settings>=2.0
```

- [ ] **Step 2: webhook/Dockerfile 생성**

```dockerfile
FROM python:3.13-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY . .
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8001"]
```

- [ ] **Step 3: webhook/config.py 생성**

```python
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env")

    redis_url: str = "redis://localhost:6379"
    github_webhook_secret: str
    notion_webhook_secret: str


settings = Settings()
```

- [ ] **Step 4: pyproject.toml 생성 (루트)**

```toml
[project]
name = "knowledge-hub"
version = "0.1.0"
requires-python = ">=3.13"

[project.optional-dependencies]
dev = [
    "pytest>=8.0",
    "pytest-asyncio>=0.23",
    "pytest-cov>=4.0",
    "httpx>=0.27",
]

[tool.pytest.ini_options]
asyncio_mode = "auto"

[tool.ruff]
target-version = "py313"
line-length = 100
```

- [ ] **Step 5: __init__ 파일 및 conftest 생성**

```bash
mkdir -p tests/test_webhook
touch tests/__init__.py tests/test_webhook/__init__.py
```

`tests/test_webhook/conftest.py`:

```python
import os
import sys
from pathlib import Path
from unittest.mock import AsyncMock

import pytest

# webhook 디렉토리를 PYTHONPATH에 추가 (플랫 임포트 지원)
sys.path.insert(0, str(Path(__file__).parent.parent.parent / "webhook"))

# config.py 로드 전 테스트용 환경변수 설정
os.environ.setdefault("GITHUB_WEBHOOK_SECRET", "test-github-secret")
os.environ.setdefault("NOTION_WEBHOOK_SECRET", "test-notion-secret")


@pytest.fixture
def mock_redis():
    redis = AsyncMock()
    redis.xadd = AsyncMock(return_value="1234-0")
    redis.close = AsyncMock()
    return redis
```

- [ ] **Step 6: 의존성 설치**

```bash
cd webhook && pip install -r requirements.txt && cd ..
pip install -e ".[dev]"
```

- [ ] **Step 7: Commit**

```bash
git add webhook/requirements.txt webhook/Dockerfile webhook/config.py \
        pyproject.toml tests/__init__.py \
        tests/test_webhook/__init__.py tests/test_webhook/conftest.py
git commit -m "chore: webhook 서비스 프로젝트 스캐폴드 추가"
```

---

## Task 2: 서명 검증 (validators.py) — TDD

**Files:**
- Create: `tests/test_webhook/test_validators.py`
- Create: `webhook/validators.py`

- [ ] **Step 1: 실패하는 테스트 작성**

`tests/test_webhook/test_validators.py`:

```python
import hashlib
import hmac


GITHUB_SECRET = "test-github-secret"
NOTION_SECRET = "test-notion-secret"


def _github_sig(body: bytes) -> str:
    digest = hmac.new(GITHUB_SECRET.encode(), body, hashlib.sha256).hexdigest()
    return f"sha256={digest}"


def _notion_sig(body: bytes) -> str:
    return hmac.new(NOTION_SECRET.encode(), body, hashlib.sha256).hexdigest()


class TestGitHubSignature:
    def test_valid_signature_passes(self):
        from validators import verify_github_signature
        body = b'{"action":"opened"}'
        assert verify_github_signature(body, _github_sig(body)) is True

    def test_wrong_signature_rejected(self):
        from validators import verify_github_signature
        assert verify_github_signature(b'{"action":"opened"}', "sha256=deadbeef") is False

    def test_missing_sha256_prefix_rejected(self):
        from validators import verify_github_signature
        body = b'{"action":"opened"}'
        raw = _github_sig(body).replace("sha256=", "")
        assert verify_github_signature(body, raw) is False

    def test_empty_signature_rejected(self):
        from validators import verify_github_signature
        assert verify_github_signature(b"body", "") is False

    def test_tampered_body_rejected(self):
        from validators import verify_github_signature
        body = b'{"action":"opened"}'
        sig = _github_sig(body)
        assert verify_github_signature(b'{"action":"closed"}', sig) is False


class TestNotionSignature:
    def test_valid_signature_passes(self):
        from validators import verify_notion_signature
        body = b'{"type":"page.updated"}'
        assert verify_notion_signature(body, _notion_sig(body)) is True

    def test_wrong_signature_rejected(self):
        from validators import verify_notion_signature
        assert verify_notion_signature(b"body", "deadbeef") is False

    def test_empty_signature_rejected(self):
        from validators import verify_notion_signature
        assert verify_notion_signature(b"body", "") is False

    def test_tampered_body_rejected(self):
        from validators import verify_notion_signature
        body = b'{"type":"page.updated"}'
        sig = _notion_sig(body)
        assert verify_notion_signature(b'{"type":"page.created"}', sig) is False
```

- [ ] **Step 2: 테스트 실패 확인**

```bash
PYTHONPATH=webhook pytest tests/test_webhook/test_validators.py -v
```

Expected: `ModuleNotFoundError: No module named 'validators'`

- [ ] **Step 3: webhook/validators.py 구현**

```python
import hashlib
import hmac

from config import settings


def verify_github_signature(body: bytes, signature: str) -> bool:
    """X-Hub-Signature-256 헤더의 HMAC-SHA256 서명을 검증한다."""
    if not signature.startswith("sha256="):
        return False
    expected = hmac.new(
        settings.github_webhook_secret.encode(),
        body,
        hashlib.sha256,
    ).hexdigest()
    return hmac.compare_digest(f"sha256={expected}", signature)


def verify_notion_signature(body: bytes, signature: str) -> bool:
    """X-Notion-Signature 헤더의 HMAC-SHA256 서명을 검증한다."""
    if not signature:
        return False
    expected = hmac.new(
        settings.notion_webhook_secret.encode(),
        body,
        hashlib.sha256,
    ).hexdigest()
    return hmac.compare_digest(expected, signature)
```

- [ ] **Step 4: 테스트 통과 확인**

```bash
PYTHONPATH=webhook pytest tests/test_webhook/test_validators.py -v
```

Expected: 9개 테스트 PASSED

- [ ] **Step 5: Commit**

```bash
git add webhook/validators.py tests/test_webhook/test_validators.py
git commit -m "feat: webhook 서명 검증 모듈 추가"
```

---

## Task 3: 이벤트 필터링 (filters.py) — TDD

**Files:**
- Create: `tests/test_webhook/test_filters.py`
- Create: `webhook/filters.py`

- [ ] **Step 1: 실패하는 테스트 작성**

`tests/test_webhook/test_filters.py`:

```python
class TestNotionFilter:
    def test_page_created_enqueued(self):
        from filters import should_enqueue_notion
        assert should_enqueue_notion({"type": "page.created", "data": {}}) is True

    def test_page_deleted_enqueued(self):
        from filters import should_enqueue_notion
        assert should_enqueue_notion({"type": "page.deleted", "data": {}}) is True

    def test_unknown_event_ignored(self):
        from filters import should_enqueue_notion
        assert should_enqueue_notion({"type": "database.updated", "data": {}}) is False

    def test_page_updated_with_has_content_changes(self):
        from filters import should_enqueue_notion
        assert should_enqueue_notion({"type": "page.updated", "data": {"has_content_changes": True}}) is True

    def test_page_updated_with_updated_blocks(self):
        from filters import should_enqueue_notion
        assert should_enqueue_notion({"type": "page.updated", "data": {"updated_blocks": ["block-id"]}}) is True

    def test_page_updated_property_only_ignored(self):
        from filters import should_enqueue_notion
        payload = {"type": "page.updated", "data": {"updated_properties": ["status", "priority"]}}
        assert should_enqueue_notion(payload) is False

    def test_page_updated_title_change_enqueued(self):
        from filters import should_enqueue_notion
        payload = {"type": "page.updated", "data": {"updated_properties": ["title", "status"]}}
        assert should_enqueue_notion(payload) is True

    def test_page_updated_fallback_no_info_enqueued(self):
        from filters import should_enqueue_notion
        assert should_enqueue_notion({"type": "page.updated", "data": {}}) is True

    def test_page_updated_no_data_key_fallback(self):
        from filters import should_enqueue_notion
        assert should_enqueue_notion({"type": "page.updated"}) is True


class TestGitHubFilter:
    def test_issues_opened_enqueued(self):
        from filters import should_enqueue_github
        assert should_enqueue_github("issues", {"action": "opened"}) is True

    def test_issues_edited_enqueued(self):
        from filters import should_enqueue_github
        assert should_enqueue_github("issues", {"action": "edited"}) is True

    def test_issues_closed_enqueued(self):
        from filters import should_enqueue_github
        assert should_enqueue_github("issues", {"action": "closed"}) is True

    def test_issues_reopened_enqueued(self):
        from filters import should_enqueue_github
        assert should_enqueue_github("issues", {"action": "reopened"}) is True

    def test_issues_labeled_ignored(self):
        from filters import should_enqueue_github
        assert should_enqueue_github("issues", {"action": "labeled"}) is False

    def test_issue_comment_created_enqueued(self):
        from filters import should_enqueue_github
        assert should_enqueue_github("issue_comment", {"action": "created"}) is True

    def test_issue_comment_edited_enqueued(self):
        from filters import should_enqueue_github
        assert should_enqueue_github("issue_comment", {"action": "edited"}) is True

    def test_issue_comment_deleted_ignored(self):
        from filters import should_enqueue_github
        assert should_enqueue_github("issue_comment", {"action": "deleted"}) is False

    def test_pull_request_ignored(self):
        from filters import should_enqueue_github
        assert should_enqueue_github("pull_request", {"action": "opened"}) is False

    def test_push_event_ignored(self):
        from filters import should_enqueue_github
        assert should_enqueue_github("push", {}) is False
```

- [ ] **Step 2: 테스트 실패 확인**

```bash
PYTHONPATH=webhook pytest tests/test_webhook/test_filters.py -v
```

Expected: `ModuleNotFoundError: No module named 'filters'`

- [ ] **Step 3: webhook/filters.py 구현**

```python
NOTION_CONTENT_EVENTS = {"page.created", "page.updated", "page.deleted"}
NOTION_CONTENT_PROPERTY_KEYS = {"title", "content", "rich_text"}

GITHUB_ALLOWED: dict[str, set[str]] = {
    "issues": {"opened", "edited", "closed", "reopened"},
    "issue_comment": {"created", "edited"},
}


def should_enqueue_notion(payload: dict) -> bool:
    """Notion 이벤트를 큐에 넣을지 판단한다.

    page.updated에서 property-only 변경이 감지되면 False를 반환한다.
    판단 정보가 없으면 True로 fallback한다 (ingestion의 content_hash에 위임).
    """
    event_type = payload.get("type", "")

    if event_type not in NOTION_CONTENT_EVENTS:
        return False

    if event_type in ("page.created", "page.deleted"):
        return True

    # page.updated: 콘텐츠 변경 여부 판단
    data = payload.get("data", {})

    if data.get("updated_blocks") or data.get("has_content_changes"):
        return True

    updated_properties = data.get("updated_properties")
    if updated_properties is not None:
        if isinstance(updated_properties, list):
            changed_keys: set[str] = set(updated_properties)
        else:
            changed_keys = set(updated_properties.keys())
        if not changed_keys & NOTION_CONTENT_PROPERTY_KEYS:
            return False  # property-only 변경

    return True  # fallback


def should_enqueue_github(event_type: str, payload: dict) -> bool:
    """GitHub 이벤트를 큐에 넣을지 판단한다."""
    if event_type not in GITHUB_ALLOWED:
        return False
    return payload.get("action", "") in GITHUB_ALLOWED[event_type]
```

- [ ] **Step 4: 테스트 통과 확인**

```bash
PYTHONPATH=webhook pytest tests/test_webhook/test_filters.py -v
```

Expected: 19개 테스트 PASSED

- [ ] **Step 5: Commit**

```bash
git add webhook/filters.py tests/test_webhook/test_filters.py
git commit -m "feat: webhook 이벤트 필터링 모듈 추가"
```

---

## Task 4: Redis 발행 (publishers.py) — TDD

**Files:**
- Create: `tests/test_webhook/test_publishers.py`
- Create: `webhook/publishers.py`

- [ ] **Step 1: 실패하는 테스트 작성**

`tests/test_webhook/test_publishers.py`:

```python
import json
from unittest.mock import AsyncMock

import pytest


@pytest.mark.asyncio
async def test_publish_calls_xadd_with_correct_stream():
    from publishers import publish_event, STREAM_NAME
    redis = AsyncMock()
    event = {"source": "notion", "event_type": "page.updated", "payload": {}, "received_at": "2026-04-16T00:00:00"}

    await publish_event(redis, event)

    redis.xadd.assert_called_once()
    assert redis.xadd.call_args[0][0] == STREAM_NAME


@pytest.mark.asyncio
async def test_publish_wraps_event_in_data_key():
    from publishers import publish_event
    redis = AsyncMock()
    event = {"source": "github", "event_type": "issues.opened", "payload": {"action": "opened"}, "received_at": "2026-04-16T00:00:00"}

    await publish_event(redis, event)

    fields = redis.xadd.call_args[0][1]
    assert "data" in fields
    parsed = json.loads(fields["data"])
    assert parsed["source"] == "github"
    assert parsed["payload"]["action"] == "opened"


@pytest.mark.asyncio
async def test_publish_preserves_korean_without_escaping():
    from publishers import publish_event
    redis = AsyncMock()
    event = {"source": "notion", "event_type": "page.updated", "payload": {"title": "연체 프로세스"}, "received_at": "2026-04-16T00:00:00"}

    await publish_event(redis, event)

    fields = redis.xadd.call_args[0][1]
    assert "연체" in fields["data"]  # ensure_ascii=False 검증
```

- [ ] **Step 2: 테스트 실패 확인**

```bash
PYTHONPATH=webhook pytest tests/test_webhook/test_publishers.py -v
```

Expected: `ModuleNotFoundError: No module named 'publishers'`

- [ ] **Step 3: webhook/publishers.py 구현**

```python
import json

from redis.asyncio import Redis

STREAM_NAME = "knowledge_hub_events"


async def publish_event(redis: Redis, event: dict) -> None:
    """이벤트를 Redis Streams에 발행한다."""
    await redis.xadd(
        STREAM_NAME,
        {"data": json.dumps(event, ensure_ascii=False)},
    )
```

- [ ] **Step 4: 테스트 통과 확인**

```bash
PYTHONPATH=webhook pytest tests/test_webhook/test_publishers.py -v
```

Expected: 3개 테스트 PASSED

- [ ] **Step 5: Commit**

```bash
git add webhook/publishers.py tests/test_webhook/test_publishers.py
git commit -m "feat: webhook Redis Streams 발행 모듈 추가"
```

---

## Task 5: 라우터 엔드포인트 (router.py) — TDD

**Files:**
- Create: `tests/test_webhook/test_router.py`
- Create: `webhook/router.py`

- [ ] **Step 1: 실패하는 테스트 작성**

`tests/test_webhook/test_router.py`:

```python
import hashlib
import hmac
import json
from unittest.mock import AsyncMock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient


GITHUB_SECRET = "test-github-secret"
NOTION_SECRET = "test-notion-secret"


def _github_sig(body: bytes) -> str:
    digest = hmac.new(GITHUB_SECRET.encode(), body, hashlib.sha256).hexdigest()
    return f"sha256={digest}"


def _notion_sig(body: bytes) -> str:
    return hmac.new(NOTION_SECRET.encode(), body, hashlib.sha256).hexdigest()


@pytest.fixture
def client(mock_redis):
    from router import router as webhook_router

    app = FastAPI()
    app.state.redis = mock_redis
    app.include_router(webhook_router)
    return TestClient(app)


class TestNotionWebhook:
    def test_valid_webhook_returns_queued(self, client, mock_redis):
        body = json.dumps({"type": "page.updated", "data": {}}).encode()
        resp = client.post(
            "/webhooks/notion",
            content=body,
            headers={"X-Notion-Signature": _notion_sig(body), "Content-Type": "application/json"},
        )
        assert resp.status_code == 200
        assert resp.json() == {"status": "queued"}
        mock_redis.xadd.assert_called_once()

    def test_invalid_signature_returns_401(self, client):
        body = json.dumps({"type": "page.updated", "data": {}}).encode()
        resp = client.post(
            "/webhooks/notion",
            content=body,
            headers={"X-Notion-Signature": "bad-sig", "Content-Type": "application/json"},
        )
        assert resp.status_code == 401

    def test_url_verification_returns_challenge(self, client):
        body = json.dumps({"type": "url_verification", "challenge": "abc123"}).encode()
        resp = client.post(
            "/webhooks/notion",
            content=body,
            headers={"X-Notion-Signature": _notion_sig(body), "Content-Type": "application/json"},
        )
        assert resp.status_code == 200
        assert resp.json() == {"challenge": "abc123"}

    def test_property_only_update_returns_ignored(self, client, mock_redis):
        body = json.dumps({"type": "page.updated", "data": {"updated_properties": ["status"]}}).encode()
        resp = client.post(
            "/webhooks/notion",
            content=body,
            headers={"X-Notion-Signature": _notion_sig(body), "Content-Type": "application/json"},
        )
        assert resp.status_code == 200
        assert resp.json() == {"status": "ignored"}
        mock_redis.xadd.assert_not_called()

    def test_redis_failure_returns_500(self, client, mock_redis):
        mock_redis.xadd.side_effect = Exception("Redis unavailable")
        body = json.dumps({"type": "page.updated", "data": {}}).encode()
        resp = client.post(
            "/webhooks/notion",
            content=body,
            headers={"X-Notion-Signature": _notion_sig(body), "Content-Type": "application/json"},
        )
        assert resp.status_code == 500


class TestGitHubWebhook:
    def test_valid_issues_opened_returns_queued(self, client, mock_redis):
        body = json.dumps({"action": "opened", "issue": {"number": 1}}).encode()
        resp = client.post(
            "/webhooks/github",
            content=body,
            headers={
                "X-Hub-Signature-256": _github_sig(body),
                "X-GitHub-Event": "issues",
                "Content-Type": "application/json",
            },
        )
        assert resp.status_code == 200
        assert resp.json() == {"status": "queued"}
        mock_redis.xadd.assert_called_once()

    def test_invalid_signature_returns_401(self, client):
        body = json.dumps({"action": "opened"}).encode()
        resp = client.post(
            "/webhooks/github",
            content=body,
            headers={
                "X-Hub-Signature-256": "sha256=bad",
                "X-GitHub-Event": "issues",
                "Content-Type": "application/json",
            },
        )
        assert resp.status_code == 401

    def test_unlisted_action_returns_ignored(self, client, mock_redis):
        body = json.dumps({"action": "labeled"}).encode()
        resp = client.post(
            "/webhooks/github",
            content=body,
            headers={
                "X-Hub-Signature-256": _github_sig(body),
                "X-GitHub-Event": "issues",
                "Content-Type": "application/json",
            },
        )
        assert resp.status_code == 200
        assert resp.json() == {"status": "ignored"}
        mock_redis.xadd.assert_not_called()

    def test_pull_request_event_returns_ignored(self, client, mock_redis):
        body = json.dumps({"action": "opened"}).encode()
        resp = client.post(
            "/webhooks/github",
            content=body,
            headers={
                "X-Hub-Signature-256": _github_sig(body),
                "X-GitHub-Event": "pull_request",
                "Content-Type": "application/json",
            },
        )
        assert resp.status_code == 200
        assert resp.json() == {"status": "ignored"}

    def test_redis_failure_returns_500(self, client, mock_redis):
        mock_redis.xadd.side_effect = Exception("Redis unavailable")
        body = json.dumps({"action": "opened"}).encode()
        resp = client.post(
            "/webhooks/github",
            content=body,
            headers={
                "X-Hub-Signature-256": _github_sig(body),
                "X-GitHub-Event": "issues",
                "Content-Type": "application/json",
            },
        )
        assert resp.status_code == 500
```

- [ ] **Step 2: 테스트 실패 확인**

```bash
PYTHONPATH=webhook pytest tests/test_webhook/test_router.py -v
```

Expected: `ModuleNotFoundError: No module named 'router'`

- [ ] **Step 3: webhook/router.py 구현**

```python
import json
from datetime import datetime, timezone

from fastapi import APIRouter, HTTPException, Request

from filters import should_enqueue_github, should_enqueue_notion
from publishers import publish_event
from validators import verify_github_signature, verify_notion_signature

router = APIRouter(prefix="/webhooks")


@router.post("/notion")
async def notion_webhook(request: Request):
    body = await request.body()
    signature = request.headers.get("X-Notion-Signature", "")

    if not verify_notion_signature(body, signature):
        raise HTTPException(status_code=401, detail="Invalid signature")

    try:
        payload = json.loads(body)
    except json.JSONDecodeError:
        raise HTTPException(status_code=400, detail="Invalid JSON")

    if payload.get("type") == "url_verification":
        return {"challenge": payload.get("challenge")}

    if not should_enqueue_notion(payload):
        return {"status": "ignored"}

    event = {
        "source": "notion",
        "event_type": payload.get("type"),
        "payload": payload,
        "received_at": datetime.now(timezone.utc).isoformat(),
    }

    try:
        await publish_event(request.app.state.redis, event)
    except Exception:
        raise HTTPException(status_code=500, detail="Failed to publish event")

    return {"status": "queued"}


@router.post("/github")
async def github_webhook(request: Request):
    body = await request.body()
    signature = request.headers.get("X-Hub-Signature-256", "")

    if not verify_github_signature(body, signature):
        raise HTTPException(status_code=401, detail="Invalid signature")

    event_type = request.headers.get("X-GitHub-Event", "")

    try:
        payload = json.loads(body)
    except json.JSONDecodeError:
        raise HTTPException(status_code=400, detail="Invalid JSON")

    if not should_enqueue_github(event_type, payload):
        return {"status": "ignored"}

    event = {
        "source": "github",
        "event_type": f"{event_type}.{payload.get('action', '')}",
        "payload": payload,
        "received_at": datetime.now(timezone.utc).isoformat(),
    }

    try:
        await publish_event(request.app.state.redis, event)
    except Exception:
        raise HTTPException(status_code=500, detail="Failed to publish event")

    return {"status": "queued"}
```

- [ ] **Step 4: 테스트 통과 확인**

```bash
PYTHONPATH=webhook pytest tests/test_webhook/test_router.py -v
```

Expected: 10개 테스트 PASSED

- [ ] **Step 5: Commit**

```bash
git add webhook/router.py tests/test_webhook/test_router.py
git commit -m "feat: webhook 라우터 엔드포인트 추가"
```

---

## Task 6: FastAPI 앱 엔트리포인트 (main.py)

**Files:**
- Create: `webhook/main.py`

- [ ] **Step 1: webhook/main.py 구현**

```python
from contextlib import asynccontextmanager

from fastapi import FastAPI
from redis.asyncio import Redis

from config import settings
from router import router


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.redis = Redis.from_url(settings.redis_url, decode_responses=True)
    yield
    await app.state.redis.close()


app = FastAPI(title="Knowledge Hub Webhook Service", lifespan=lifespan)
app.include_router(router)
```

- [ ] **Step 2: 로컬 기동 확인 (Redis 실행 필요)**

```bash
docker compose up -d redis
cd webhook && GITHUB_WEBHOOK_SECRET=test NOTION_WEBHOOK_SECRET=test uvicorn main:app --reload --port 8001
```

Expected: `Application startup complete.` — `http://localhost:8001/docs` 에서 `/webhooks/notion`, `/webhooks/github` 엔드포인트 확인

- [ ] **Step 3: Commit**

```bash
git add webhook/main.py
git commit -m "feat: webhook FastAPI 앱 엔트리포인트 추가"
```

---

## Task 7: 전체 테스트 및 최종 검증

- [ ] **Step 1: 전체 테스트 실행**

```bash
PYTHONPATH=webhook pytest tests/test_webhook/ -v --cov=webhook --cov-report=term-missing
```

Expected 출력:
```
tests/test_webhook/test_validators.py .........  9 passed
tests/test_webhook/test_filters.py ...................  19 passed
tests/test_webhook/test_publishers.py ...  3 passed
tests/test_webhook/test_router.py ..........  10 passed

---------- coverage ----------
webhook/validators.py    100%
webhook/filters.py        97%
webhook/publishers.py    100%
webhook/router.py         95%
TOTAL                     97%
```

- [ ] **Step 2: 최종 Commit**

```bash
git add -A
git commit -m "feat: webhook 서비스 구현 완료 (서명 검증·이벤트 필터링·Redis 발행)"
```
