# Test Environment Variable Consolidation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 모든 테스트 환경변수를 `pyproject.toml [tool.pytest.ini_options] env` 단일 위치에서만 관리하고, conftest.py 파일들의 `os.environ` 설정 코드를 제거한다.

**Architecture:** pytest-env 플러그인이 pytest 시작 시 pyproject.toml의 `env` 섹션을 읽어 환경변수를 주입한다. conftest.py에서 `os.environ` 직접 대입(특히 root conftest의 `os.environ[key] = value`)은 pytest-env가 설정한 값을 덮어쓰므로 pyproject.toml이 실질적인 소스가 되지 못한다.

**Tech Stack:** Python 3.13+, pytest 8+, pytest-env 1.1+

---

## 현황 분석

### 문제점

| 파일 | 문제 |
|------|------|
| `conftest.py` (root) | `os.environ[key] = value` 직접 대입 → pytest-env 값을 덮어씀 |
| `ingestion/tests/conftest.py` | `os.environ.setdefault()` 중복 설정 |
| `webhook/tests/unit/conftest.py` | `os.environ.setdefault()` + sys.path 중복 설정 (root conftest와 겹침) |
| `pyproject.toml` `env` 섹션 | `DATABASE_URL`, `REDIS_URL` 누락 |

### 서비스별 필요 환경변수

**webhook/config.py 필수값:**
- `GITHUB_WEBHOOK_SECRET` ✓ (pyproject.toml 있음)
- `NOTION_WEBHOOK_SECRET` ✓ (pyproject.toml 있음)
- `REDIS_URL` (기본값 있지만 테스트용 포트 6380으로 명시 필요) → pyproject.toml에 추가 필요

**ingestion/config.py 필수값:**
- `DATABASE_URL` → pyproject.toml에 추가 필요
- `REDIS_URL` → pyproject.toml에 추가 필요
- `NOTION_API_KEY` ✓ (pyproject.toml 있음)
- `GITHUB_TOKEN` ✓ (pyproject.toml 있음)
- `OPENAI_API_KEY` ✓ (pyproject.toml 있음)
- `ANTHROPIC_API_KEY` ✓ (pyproject.toml 있음)

### ingestion/config.py 유효성 검증 규칙 (테스트 값이 통과해야 함)
- API 키: 최소 20자 이상
- API 키: `X{10+}` 패턴 거부 (placeholder 감지)
- DATABASE_URL: `khub_local`, `khub:khub`, `:password@` 포함 시 거부

현재 pyproject.toml의 값들은 모두 이 검증을 통과한다 (`secret_notion_dummy_key_1234567890` = 34자, X 패턴 없음 등).

---

## File Structure

```
pyproject.toml                          # MODIFY: env 섹션에 DATABASE_URL, REDIS_URL 추가
conftest.py                             # MODIFY: os.environ 블록 제거 (22-37번째 줄)
ingestion/tests/conftest.py             # MODIFY: os.environ.setdefault 블록 제거
webhook/tests/unit/conftest.py          # MODIFY: os.environ + sys.path 코드 제거, 불필요 import 정리
```

---

## Task 1: pyproject.toml 에 누락된 환경변수 추가

**Files:**
- Modify: `pyproject.toml` (lines 66-73, `env` 섹션)

- [ ] **Step 1: `DATABASE_URL`과 `REDIS_URL`을 pyproject.toml env 섹션에 추가**

현재 상태:
```toml
env = [
    "GITHUB_WEBHOOK_SECRET=test-github-secret",
    "NOTION_WEBHOOK_SECRET=test-notion-secret",
    "NOTION_API_KEY=secret_notion_dummy_key_1234567890",
    "GITHUB_TOKEN=ghp_dummy_github_token_1234567890",
    "OPENAI_API_KEY=sk-test-dummy-openai-key-123456",
    "ANTHROPIC_API_KEY=sk-ant-test-dummy-anthropic-key-123456",
]
```

변경 후:
```toml
env = [
    # Webhook service
    "GITHUB_WEBHOOK_SECRET=test-github-secret",
    "NOTION_WEBHOOK_SECRET=test-notion-secret",
    # Ingestion / Query service
    "DATABASE_URL=postgresql+asyncpg://test:test@localhost:5433/test",
    "REDIS_URL=redis://localhost:6380",
    "NOTION_API_KEY=secret_notion_dummy_key_1234567890",
    "GITHUB_TOKEN=ghp_dummy_github_token_1234567890",
    "OPENAI_API_KEY=sk-test-dummy-openai-key-123456",
    "ANTHROPIC_API_KEY=sk-ant-test-dummy-anthropic-key-123456",
]
```

> **값 검증 메모:**
> - `DATABASE_URL`: `test:test@` 패턴 → `reject_default_credentials` 통과 ✓
> - `NOTION_API_KEY`: 34자, X 패턴 없음 → `reject_placeholder_api_keys` 통과 ✓
> - `GITHUB_TOKEN`: 36자, X 패턴 없음 → 통과 ✓
> - `OPENAI_API_KEY`: 47자, X 패턴 없음 → 통과 ✓
> - `ANTHROPIC_API_KEY`: 57자, X 패턴 없음 → 통과 ✓

- [ ] **Step 2: pytest-env 플러그인이 값을 올바르게 읽는지 확인**

```bash
cd /Users/gong-gyuheon/git/knowledge-hub
python -m pytest --collect-only -q 2>&1 | head -5
```

Expected: 오류 없이 테스트 목록이 출력됨 (혹은 "no tests ran")

- [ ] **Step 3: Commit**

```bash
git add pyproject.toml
git commit -m "test: add DATABASE_URL and REDIS_URL to pyproject.toml test env"
```

---

## Task 2: root conftest.py에서 os.environ 블록 제거

**Files:**
- Modify: `conftest.py` (root, lines 16-37)

> **핵심 문제:** root conftest.py의 `os.environ[key] = value` 직접 대입은 pytest-env가 주입한 값을 덮어쓴다. Task 1 완료 후에는 이 코드가 불필요해진다.

- [ ] **Step 1: root conftest.py에서 os.environ 설정 코드 제거 및 불필요 import 정리**

현재 상태 (`conftest.py` lines 16-37):
```python
from __future__ import annotations

import os
import sys
from pathlib import Path

# IMPORTANT: Set these BEFORE any imports that might load config.py
# Set required environment variables before any imports
# These must match the field names in config.py Settings class
# API keys must be at least 20 characters per config.py validation
os.environ["DATABASE_URL"] = "postgresql+asyncpg://test:test@localhost:5433/test"
os.environ["NOTION_API_KEY"] = (
    "test-notion-api-key-for-testing-purposes-only-min-length-20"
)
os.environ["GITHUB_TOKEN"] = "test-github-token-for-testing-purposes-only-min-length-20"
os.environ["OPENAI_API_KEY"] = (
    "test-openai-api-key-for-testing-purposes-only-min-length-20"
)
os.environ["ANTHROPIC_API_KEY"] = (
    "test-anthropic-api-key-for-testing-purposes-only-min-length-20"
)
os.environ["REDIS_URL"] = "redis://localhost:6380"

_ROOT = Path(__file__).parent
```

변경 후:
```python
from __future__ import annotations

import sys
from pathlib import Path

_ROOT = Path(__file__).parent
```

나머지 코드 (`_SERVICES`, `_activate_service`, `pytest_pycollect_makemodule`, `pytest_runtest_setup`)는 **그대로 유지**한다. 이 코드는 환경변수와 무관하게 서비스 간 모듈 네임스페이스 격리를 위한 것이다.

- [ ] **Step 2: 변경 후 conftest.py 전체 내용 확인**

변경 후 `conftest.py`는 다음과 같아야 한다:
```python
"""Root conftest: isolate service module namespaces for multi-service test runs.

Problem: webhook/, ingestion/, query/ each have their own config.py. When pytest
runs tests from multiple services together, all service directories are on sys.path
simultaneously, so `from config import settings` is ambiguous.

Solution:
  pytest_pycollect_makemodule  — fires before each test module is imported (collection).
                                  Sets sys.path[0] to the right service dir so module-level
                                  imports (`from embedder import embed`) use the right config.
  pytest_runtest_setup         — fires before each test executes.
                                  Resets sys.path[0] and clears 'config' from sys.modules
                                  for deferred imports (`from worker import run` inside tests).
"""

from __future__ import annotations

import sys
from pathlib import Path

_ROOT = Path(__file__).parent

_SERVICES: dict[str, str] = {
    "ingestion": str(_ROOT / "ingestion"),
    "webhook": str(_ROOT / "webhook"),
    "query": str(_ROOT / "query"),
}

# Force config reload for each service to pick up environment variables
for svc_name, svc_dir in _SERVICES.items():
    config_path = Path(svc_dir) / "config.py"
    if config_path.exists():
        # Clear and reload config module to pick up env vars
        sys.modules.pop(f"{svc_name}.config", None)


def _activate_service(item_path: str) -> None:
    for svc, svc_dir in _SERVICES.items():
        if f"/{svc}/tests/" in item_path:
            if svc_dir in sys.path:
                sys.path.remove(svc_dir)
            sys.path.insert(0, svc_dir)
            sys.modules.pop("config", None)
            break


def pytest_pycollect_makemodule(module_path: Path, parent) -> None:  # noqa: ANN001
    """Set correct service path before each test module is imported (collection time)."""
    _activate_service(str(module_path))
    return None  # use default Module collector


def pytest_runtest_setup(item) -> None:  # noqa: ANN001
    """Reset service path before each test runs (execution time)."""
    _activate_service(str(item.fspath))
```

- [ ] **Step 3: webhook 단위 테스트 실행하여 환경변수가 정상 주입되는지 확인**

```bash
cd /Users/gong-gyuheon/git/knowledge-hub
python -m pytest webhook/tests/unit -v --no-header 2>&1 | tail -20
```

Expected: 테스트가 통과하거나, 환경변수 관련 오류 없이 실패 (다른 이유로 실패하는 경우 별도 확인)

- [ ] **Step 4: Commit**

```bash
git add conftest.py
git commit -m "test: remove os.environ assignments from root conftest, rely on pytest-env"
```

---

## Task 3: ingestion/tests/conftest.py 정리

**Files:**
- Modify: `ingestion/tests/conftest.py`

- [ ] **Step 1: os.environ.setdefault 블록 및 불필요 import 제거**

현재 상태:
```python
# Ingestion service test configuration.
# sys.path and module isolation is handled by the root conftest.py hooks.

import os
import sys
from pathlib import Path

import pytest


# Add ingestion directory to path for imports
ingestion_dir = str(Path(__file__).parent.parent)
sys.path.insert(0, ingestion_dir)


# Set required environment variables before any imports
# These must match the field names in config.py Settings class
# API keys must be at least 20 characters per config.py validation
os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://test:test@localhost:5433/test")
os.environ.setdefault("NOTION_API_KEY", "test-notion-api-key-for-testing-purposes-only-min-length-20")
os.environ.setdefault("GITHUB_TOKEN", "test-github-token-for-testing-purposes-only-min-length-20")
os.environ.setdefault("OPENAI_API_KEY", "test-openai-api-key-for-testing-purposes-only-min-length-20")
os.environ.setdefault("ANTHROPIC_API_KEY", "test-anthropic-api-key-for-testing-purposes-only-min-length-20")
os.environ.setdefault("REDIS_URL", "redis://localhost:6380")
```

변경 후:
```python
# Ingestion service test configuration.
# sys.path and module isolation is handled by the root conftest.py hooks.
# Environment variables are managed exclusively via pyproject.toml [tool.pytest.ini_options] env.

import sys
from pathlib import Path

# Add ingestion directory to path for imports
ingestion_dir = str(Path(__file__).parent.parent)
sys.path.insert(0, ingestion_dir)
```

> **주의:** `sys.path.insert`는 root conftest의 `_activate_service`와 겹치지만, 서비스 테스트를 단독 실행할 경우를 위해 남겨둔다.

- [ ] **Step 2: ingestion 단위 테스트 실행**

```bash
cd /Users/gong-gyuheon/git/knowledge-hub
python -m pytest ingestion/tests/unit -v --no-header 2>&1 | tail -20
```

Expected: 환경변수 관련 오류 없이 실행됨

- [ ] **Step 3: Commit**

```bash
git add ingestion/tests/conftest.py
git commit -m "test: remove os.environ.setdefault from ingestion conftest, rely on pytest-env"
```

---

## Task 4: webhook/tests/unit/conftest.py 정리

**Files:**
- Modify: `webhook/tests/unit/conftest.py`

- [ ] **Step 1: os.environ 설정 코드 및 중복 sys.path 코드 제거**

현재 상태:
```python
import os
import sys
from pathlib import Path
from unittest.mock import AsyncMock

import pytest

# webhook 디렉토리를 PYTHONPATH에 추가
sys.path.insert(0, str(Path(__file__).parent.parent.parent))

# 테스트용 환경변수 설정
os.environ.setdefault("GITHUB_WEBHOOK_SECRET", "test-github-secret")
os.environ.setdefault("NOTION_WEBHOOK_SECRET", "test-notion-secret")


@pytest.fixture
def mock_redis():
    redis = AsyncMock()
    redis.xadd = AsyncMock(return_value="1234-0")
    redis.close = AsyncMock()
    return redis
```

변경 후:
```python
from unittest.mock import AsyncMock

import pytest


@pytest.fixture
def mock_redis():
    redis = AsyncMock()
    redis.xadd = AsyncMock(return_value="1234-0")
    redis.close = AsyncMock()
    return redis
```

> **제거 근거:**
> - `sys.path.insert(0, str(Path(__file__).parent.parent.parent))` → root conftest의 `_activate_service`가 처리
> - `os.environ.setdefault("GITHUB_WEBHOOK_SECRET", ...)` → pyproject.toml에 이미 있음
> - `os.environ.setdefault("NOTION_WEBHOOK_SECRET", ...)` → pyproject.toml에 이미 있음

- [ ] **Step 2: webhook 단위 테스트 전체 실행**

```bash
cd /Users/gong-gyuheon/git/knowledge-hub
python -m pytest webhook/tests/unit -v --no-header 2>&1 | tail -20
```

Expected: 기존과 동일하게 통과

- [ ] **Step 3: Commit**

```bash
git add webhook/tests/unit/conftest.py
git commit -m "test: remove os.environ and redundant sys.path from webhook unit conftest"
```

---

## Task 5: 전체 테스트 실행 및 최종 검증

- [ ] **Step 1: 전체 단위 테스트 실행**

```bash
cd /Users/gong-gyuheon/git/knowledge-hub
python -m pytest webhook/tests/unit ingestion/tests/unit -v 2>&1 | tail -30
```

Expected: 기존 대비 동일한 pass/fail 결과

- [ ] **Step 2: 환경변수 소스 검증 (pytest-env가 올바른 값을 주입하는지)**

```bash
cd /Users/gong-gyuheon/git/knowledge-hub
python -m pytest --co -q 2>&1 | grep -E "ERROR|error" | head -10
```

Expected: 환경변수 관련 ValidationError 없음

- [ ] **Step 3: 최종 커밋 (필요시)**

변경사항이 모두 개별 커밋으로 나뉘어 있으므로 추가 커밋 불필요.

---

## Self-Review

### Spec Coverage
- [x] pyproject.toml에 `DATABASE_URL`, `REDIS_URL` 추가 → Task 1
- [x] root conftest.py `os.environ` 제거 → Task 2
- [x] ingestion/tests/conftest.py `os.environ.setdefault` 제거 → Task 3
- [x] webhook/tests/unit/conftest.py `os.environ.setdefault` + 중복 sys.path 제거 → Task 4
- [x] 전체 테스트 검증 → Task 5

### Placeholder Scan
없음 — 모든 단계에 구체적인 코드와 명령어가 포함되어 있음.

### Type Consistency
해당 없음 (Python type 변경 없음).
