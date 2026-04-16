# 테스트 구조 리팩토링 구현 계획

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Knowledge Hub 프로젝트의 테스트를 3계층 구조(단위/통합/E2E)로 재구성하고, 로컬/CI 환경에서 각각 최적화된 실행 방식을 구축한다.

**Architecture:** 각 서비스 내부에 `tests/unit/`와 `tests/integration/` 배치, 프로젝트 루트에 `tests/e2e/` 배치. 로컬에서는 docker-compose.test.yml, CI에서는 Testcontainers 사용.

**Tech Stack:** Python 3.13+, pytest, pytest-asyncio, testcontainers, docker-compose

---

## 파일 맵

| 파일 | 역할 | 상태 |
|------|------|------|
| `docker-compose.test.yml` | 테스트용 Redis/PostgreSQL 컨테이너 정의 | 생성 |
| `pyproject.toml` | pytest 설정 및 testcontainers 의존성 추가 | 수정 |
| `webhook/tests/unit/` | webhook 단위 테스트 | 이동/생성 |
| `webhook/tests/integration/` | webhook 통합 테스트 | 생성 |
| `webhook/tests/integration/conftest.py` | 통합 테스트 픽스처 (환경 탐지) | 생성 |
| `webhook/tests/integration/test_redis_integration.py` | Redis 통합 테스트 | 생성 |
| `tests/e2e/` | E2E 테스트 디렉토리 | 생성 |
| `tests/e2e/conftest.py` | E2E 테스트 픽스처 | 생성 |
| `tests/e2e/test_full_pipeline.py` | 전체 파이프라인 테스트 | 생성 |
| `webhook/tests/` | 기존 중복 테스트 디렉토리 | 삭제 |

---

## Task 1: pyproject.toml 업데이트

**Files:**
- Modify: `pyproject.toml`

- [ ] **Step 1: testcontainers 의존성 추가**

```toml
[project.optional-dependencies]
test = [
    "pytest>=8.0",
    "pytest-asyncio>=0.23",
    "pytest-cov>=4.0",
    "httpx>=0.27",
    "testcontainers[redis]>=4.0",
    "testcontainers[postgres]>=4.0",
]
```

- [ ] **Step 2: pytest 설정 추가**

```toml
[tool.pytest.ini_options]
asyncio_mode = "auto"
testpaths = [
    "webhook/tests",
    "ingestion/tests",
    "query/tests",
    "tests/e2e",
]
pythonpath = "webhook"
```

- [ ] **Step 3: Commit**

```bash
uv add --extra test
git add pyproject.toml uv.lock
git commit -m "chore: 테스트 구조 리팩토링 - testcontainers 및 pytest 설정 추가"
```

---

## Task 2: docker-compose.test.yml 생성

**Files:**
- Create: `docker-compose.test.yml`

- [ ] **Step 1: docker-compose.test.yml 생성**

```yaml
services:
  redis-test:
    image: redis:7
    ports:
      - "6380:6379"
    command: redis-server --save "" --appendonly no

  postgres-test:
    image: pgvector/pgvector:pg16
    environment:
      POSTGRES_DB: knowledge_hub_test
      POSTGRES_USER: test
      POSTGRES_PASSWORD: test
    ports:
      - "5433:5432"
```

- [ ] **Step 2: Commit**

```bash
git add docker-compose.test.yml
git commit -m "chore: 테스트용 docker-compose 설정 추가"
```

---

## Task 3: webhook 단위 테스트 재배치

**Files:**
- Create: `webhook/tests/unit/conftest.py`
- Move: `tests/test_webhook/*` → `webhook/tests/unit/`
- Delete: `webhook/tests/`

- [ ] **Step 1: webhook/tests/unit/ 디렉토리 생성**

```bash
mkdir -p webhook/tests/unit
```

- [ ] **Step 2: conftest.py 생성**

```python
import os
import sys
from pathlib import Path

# webhook 디렉토리를 PYTHONPATH에 추가
sys.path.insert(0, str(Path(__file__).parent.parent.parent))

# 테스트용 환경변수 설정
os.environ.setdefault("GITHUB_WEBHOOK_SECRET", "test-github-secret")
os.environ.setdefault("NOTION_WEBHOOK_SECRET", "test-notion-secret")
```

- [ ] **Step 3: 기존 테스트 파일 이동**

```bash
mv tests/test_webhook/test_validators.py webhook/tests/unit/
mv tests/test_webhook/test_filters.py webhook/tests/unit/
mv tests/test_webhook/test_publishers.py webhook/tests/unit/
mv tests/test_webhook/test_router.py webhook/tests/unit/
```

- [ ] **Step 4: webhook/tests/ 중복 디렉토리 삭제**

```bash
rm -rf webhook/tests
```

- [ ] **Step 5: 단위 테스트 실행 확인**

```bash
PYTHONPATH=webhook uv run pytest webhook/tests/unit/ -v
```

Expected: 41 passed (현재와 동일한 결과)

- [ ] **Step 6: Commit**

```bash
git add webhook/tests/unit tests/test_webhook
git commit -m "refactor: webhook 단위 테스트를 서비스 내부로 이동"
```

---

## Task 4: webhook 통합 테스트 구조 생성

**Files:**
- Create: `webhook/tests/integration/conftest.py`
- Create: `webhook/tests/integration/test_redis_integration.py`

- [ ] **Step 1: 통합 테스트 디렉토리 생성**

```bash
mkdir -p webhook/tests/integration
```

- [ ] **Step 2: conftest.py 생성 (환경 탐지)**

```python
import os
import sys
import pytest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent.parent))

def _is_ci():
    return os.getenv("CI") is not None

def _get_redis_url():
    if _is_ci():
        # CI: Testcontainers로 자동 관리 (추후 구현)
        return os.getenv("REDIS_URL", "redis://localhost:6379")
    else:
        # 로컬: docker-compose.test.yml의 고정 포트
        return "redis://localhost:6380"

@pytest.fixture
async def redis_client():
    from redis.asyncio import Redis
    
    url = _get_redis_url()
    redis = Redis.from_url(url, decode_responses=True)
    
    yield redis
    
    await redis.close()
```

- [ ] **Step 3: Redis 통합 테스트 작성**

```python
import pytest

class TestRedisIntegration:
    @pytest.mark.asyncio
    async def test_redis_connection(redis_client):
        """실제 Redis에 연결 및 기본 동작 확인"""
        await redis_client.set("test_key", "test_value")
        result = await redis_client.get("test_key")
        assert result == "test_value"
        await redis_client.delete("test_key")
    
    @pytest.mark.asyncio
    async def test_redis_stream_publish(redis_client):
        """Redis Streams xadd 동작 확인"""
        stream_name = "knowledge_hub_events_test"
        data = {"source": "test", "event_type": "test"}
        
        # xadd로 데이터 발행
        result_id = await redis_client.xadd(
            stream_name,
            {"data": '{"test": "data"}'}
        )
        assert result_id is not None
        
        # 데이터 정리
        await redis_client.delete(stream_name)
```

- [ ] **Step 4: 통합 테스트 실행 확인 (로컬)**

```bash
# 먼저 테스트용 Redis 시작
docker-compose -f docker-compose.test.yml up -d redis-test

# 통합 테스트 실행
PYTHONPATH=webhook uv run pytest webhook/tests/integration/ -v
```

Expected: 통합 테스트 PASSED

- [ ] **Step 5: 테스트용 Redis 정리**

```bash
docker-compose -f docker-compose.test.yml down
```

- [ ] **Step 6: Commit**

```bash
git add webhook/tests/integration
git commit -m "feat: webhook 통합 테스트 구조 추가 (Redis 연결 검증)"
```

---

## Task 5: E2E 테스트 구조 생성

**Files:**
- Create: `tests/e2e/conftest.py`
- Create: `tests/e2e/test_full_pipeline.py`

- [ ] **Step 1: E2E 테스트 디렉토리 생성**

```bash
mkdir -p tests/e2e
```

- [ ] **Step 2: conftest.py 생성**

```python
import os
import pytest

def _is_ci():
    return os.getenv("CI") is not None

@pytest.fixture(scope="session")
def redis_url():
    if _is_ci():
        # CI: Testcontainers
        return os.getenv("REDIS_URL")
    else:
        # 로컬: docker-compose.test.yml
        return "redis://localhost:6380"

@pytest.fixture(scope="session")
def postgres_url():
    if _is_ci():
        # CI: Testcontainers
        return os.getenv("DATABASE_URL")
    else:
        # 로컬: docker-compose.test.yml
        return "postgresql+asyncpg://test:test@localhost:5433/knowledge_hub_test"
```

- [ ] **Step 3: E2E 테스트 스켈레톤 작성**

```python
import pytest

class TestFullPipeline:
    @pytest.mark.e2e
    def test_webhook_to_ingestion_to_query():
        """
        완전한 파이프라인 E2E 테스트:
        1. webhook 서버에 HTTP POST로 이벤트 발송
        2. Redis Streams에서 이벤트 대기
        3. ingestion worker가 이벤트 처리
        4. DB에 문서/청크 저장
        5. query API에서 검색 가능한지 확인
        
        참고: 이 테스트는 ingestion/query 서비스 구현 후 작성
        """
        # 일단 구조만 확립 - 실제 구현은 추후
        assert True  # placeholder
```

- [ ] **Step 5: Commit**

```bash
git add tests/e2e
git commit -m "feat: E2E 테스트 구조 추가 (전체 파이프라인 테스트)"
```

---

## Task 6: ingestion/query 서비스 테스트 구조 적용

**Files:**
- Create: `ingestion/tests/unit/`, `ingestion/tests/integration/`
- Create: `query/tests/unit/`, `query/tests/integration/`

- [ ] **Step 1: ingestion 테스트 구조 생성**

```bash
mkdir -p ingestion/tests/unit
mkdir -p ingestion/tests/integration
touch ingestion/tests/unit/__init__.py
touch ingestion/tests/integration/__init__.py
```

- [ ] **Step 2: query 테스트 구조 생성**

```bash
mkdir -p query/tests/unit
mkdir -p query/tests/integration
touch query/tests/unit/__init__.py
touch query/tests/integration/__init__.py
```

- [ ] **Step 3: placeholder 단위 테스트 생성**

```python
# ingestion/tests/unit/test_chunker.py
def test_placeholder():
    assert True

# query/tests/unit/test_retriever.py
def test_placeholder():
    assert True
```

- [ ] **Step 4: Commit**

```bash
git add ingestion/tests query/tests
git commit -m "chore: ingestion/query 테스트 구조 추가 (placeholder 테스트)"
```

---

## Task 7: 최종 검증 및 문서 업데이트

- [ ] **Step 1: 전체 테스트 실행**

```bash
# 단위 테스트
pytest webhook/tests/unit -v

# 통합 테스트 (로컬)
docker-compose -f docker-compose.test.yml up -d
pytest webhook/tests/integration -v
```

- [ ] **Step 2: README.md 테스트 섹션 업데이트 완료**

이미 Task 0에서 완료됨

- [ ] **Step 3: CLAUDE.md 테스트 섹션 업데이트 완료**

이미 Task 0에서 완료됨

- [ ] **Step 4: .claude/skills/knowledge-hub/SKILL.md 업데이트 완료**

이미 Task 0에서 완료됨

- [ ] **Step 5: 최종 Commit**

```bash
git add -A
git commit -m "docs: 테스트 구조 리팩토링 완료

- 3계층 테스트 구조 도입 (단위/통합/E2E)
- 로컬/CI 환경별 실행 방식 정의
- 각 서비스 독립 테스트 구조 완성
"
```
