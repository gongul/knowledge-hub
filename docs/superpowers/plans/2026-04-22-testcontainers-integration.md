# Testcontainers 통합 테스트 구현 계획

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 통합 테스트가 `pytest -m integration` 한 명령으로 컨테이너 기동부터 정리까지 자동 완결되도록, 분산된 testcontainers 사용을 session-scoped 중앙 관리 방식으로 통합한다.

**Architecture:** 루트 `conftest.py`에 Redis/Postgres 컨테이너와 URL fixture를 session scope로 추가한다. 서비스별 integration conftest는 이 URL fixture를 받아 클라이언트/세션을 function scope로 생성한다. pytest lazy fixture 평가로 `-m integration` 실행 시에만 컨테이너가 기동된다.

**Tech Stack:** Python 3.13, pytest 8+, pytest-asyncio 0.23+ (`asyncio_mode=auto`), testcontainers[redis,postgres] 4+, redis-py async, SQLAlchemy 2.0 async (asyncpg), pgvector/pgvector:pg16

---

## 파일 구조

| 파일 | 변경 | 내용 |
|------|------|------|
| `conftest.py` | **수정** | 기존 sys.path 로직 유지 + `redis_container`, `postgres_container`, `redis_url`, `postgres_url` 추가 |
| `webhook/tests/integration/conftest.py` | **수정** | `_is_ci()` 제거, `redis_url` fixture로 교체, `test_client` 추가 |
| `ingestion/tests/integration/conftest.py` | **수정** | module-scoped 컨테이너 제거, 루트 `redis_url`/`postgres_url` 기반 `redis_client`, `db_session` 추가 |
| `ingestion/tests/integration/test_debounce_integration.py` | **수정** | 로컬 `redis_client` fixture 제거, conftest 것 사용, 정리 fixture 추가 |
| `ingestion/tests/integration/test_store_integration.py` | **수정** | 로컬 `session` fixture 제거, conftest의 `db_session` 사용 |
| `pyproject.toml` | **수정** | `integration` marker 설명에 `requires Docker` 추가 |

---

### Task 1: 루트 conftest.py에 Redis container + URL fixture 추가

**Files:**
- Modify: `conftest.py`

- [ ] **Step 1: 현재 conftest.py 끝에 Redis fixture 추가**

기존 sys.path 로직(pytest_pycollect_makemodule, pytest_runtest_setup)은 그대로 유지하고 아래 코드를 파일 끝에 append한다.

```python
# ── Integration test infrastructure ──────────────────────────────────────────

import pytest
from testcontainers.redis import RedisContainer
from testcontainers.postgres import PostgresContainer


@pytest.fixture(scope="session")
def redis_container():
    with RedisContainer("redis:7") as container:
        yield container


@pytest.fixture(scope="session")
def redis_url(redis_container):
    host = redis_container.get_container_host_ip()
    port = redis_container.get_exposed_port(6379)
    return f"redis://{host}:{port}"
```

- [ ] **Step 2: redis_url fixture 동작 검증 테스트 실행**

기존 webhook 통합 테스트가 아직 고정 포트를 보고 있으므로, 단순 smoke 테스트를 임시로 실행한다.

```bash
cd /Users/gong-gyuheon/git/knowledge-hub
pytest webhook/tests/integration/ -m integration -v --collect-only
```

Expected: 테스트 수집 성공, 오류 없음

- [ ] **Step 3: commit**

```bash
git add conftest.py
git commit -m "test: 루트 conftest에 Redis testcontainers session fixture 추가"
```

---

### Task 2: 루트 conftest.py에 Postgres container + URL fixture 추가

**Files:**
- Modify: `conftest.py`

- [ ] **Step 1: conftest.py 끝에 Postgres fixture 추가**

Task 1에서 추가한 Redis 블록 바로 뒤에 이어서 작성한다.

```python
@pytest.fixture(scope="session")
def postgres_container():
    with PostgresContainer(
        image="pgvector/pgvector:pg16",
        dbname="knowledge_hub_test",
        username="test",
        password="test",
    ) as container:
        yield container


@pytest.fixture(scope="session")
def postgres_url(postgres_container):
    host = postgres_container.get_container_host_ip()
    port = postgres_container.get_exposed_port(5432)
    return f"postgresql+asyncpg://test:test@{host}:{port}/knowledge_hub_test"
```

- [ ] **Step 2: Postgres fixture 수집 확인**

```bash
pytest ingestion/tests/integration/ -m integration -v --collect-only
```

Expected: 수집 성공, import 오류 없음

- [ ] **Step 3: commit**

```bash
git add conftest.py
git commit -m "test: 루트 conftest에 Postgres testcontainers session fixture 추가"
```

---

### Task 3: webhook 통합 테스트 conftest 리팩토링

**Files:**
- Modify: `webhook/tests/integration/conftest.py`

현재 파일은 `_is_ci()`, `_get_redis_url()`로 고정 포트(6380)를 참조한다. 루트의 `redis_url` fixture로 교체한다.

- [ ] **Step 1: webhook/tests/integration/conftest.py 전체 교체**

```python
# webhook/tests/integration/conftest.py
import sys
from pathlib import Path

import pytest
from redis.asyncio import Redis

sys.path.insert(0, str(Path(__file__).parent.parent.parent))


@pytest.fixture
async def redis_client(redis_url):
    """루트 conftest의 redis_url을 받아 클라이언트 생성."""
    client = Redis.from_url(redis_url, decode_responses=True)
    yield client
    await client.aclose()
```

- [ ] **Step 2: 기존 webhook Redis 통합 테스트 실행**

```bash
pytest webhook/tests/integration/ -m integration -v
```

Expected:
```
PASSED webhook/tests/integration/test_redis_integration.py::test_redis_connection
PASSED webhook/tests/integration/test_redis_integration.py::test_redis_stream_publish
```

두 테스트 모두 PASS. Redis 컨테이너가 자동으로 기동/정리된다.

- [ ] **Step 3: commit**

```bash
git add webhook/tests/integration/conftest.py
git commit -m "test(webhook): _is_ci() 제거, testcontainers redis_url fixture로 교체"
```

---

### Task 4: ingestion 통합 테스트 conftest 리팩토링

**Files:**
- Modify: `ingestion/tests/integration/conftest.py`

현재 파일은 module-scoped `postgresql`, `redis_container`를 직접 정의한다. 루트 session-scoped fixture로 교체하고, `redis_client`와 `db_session`을 제공한다.

- [ ] **Step 1: ingestion/tests/integration/conftest.py 전체 교체**

```python
# ingestion/tests/integration/conftest.py
import pytest
from redis.asyncio import Redis
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from models import Base


@pytest.fixture
async def redis_client(redis_url):
    """루트 conftest의 redis_url 기반 Redis 클라이언트."""
    client = Redis.from_url(redis_url, decode_responses=True)
    yield client
    await client.aclose()


@pytest.fixture
async def db_session(postgres_url):
    """
    Postgres 세션.
    - 스키마 생성: CREATE EXTENSION + create_all (멱등, 첫 실행에만 실제 생성)
    - 격리: 각 테스트 후 DELETE로 데이터 정리
    - pool_pre_ping: 컨테이너 재시작 후 끊긴 연결 자동 감지
    """
    engine = create_async_engine(postgres_url, pool_pre_ping=True)

    async with engine.begin() as conn:
        await conn.execute(text("CREATE EXTENSION IF NOT EXISTS vector"))
        await conn.run_sync(Base.metadata.create_all)

    factory = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    async with factory() as session:
        yield session

    async with engine.begin() as conn:
        await conn.execute(text("DELETE FROM chunks"))
        await conn.execute(text("DELETE FROM documents"))

    await engine.dispose()
```

- [ ] **Step 2: 수집 확인 (실행 전)**

```bash
pytest ingestion/tests/integration/ -m integration -v --collect-only
```

Expected: 수집 성공, `redis_client`/`db_session` fixture 참조 오류 없음

- [ ] **Step 3: commit**

```bash
git add ingestion/tests/integration/conftest.py
git commit -m "test(ingestion): session-scoped testcontainers fixtures로 통합 테스트 conftest 재작성"
```

---

### Task 5: test_debounce_integration.py 리팩토링

**Files:**
- Modify: `ingestion/tests/integration/test_debounce_integration.py`

현재 파일은 `redis_container`를 직접 받아 `redis_client`를 로컬 fixture로 정의한다. conftest의 `redis_client`로 교체하고, 키 정리 로직을 autouse fixture로 분리한다.

- [ ] **Step 1: test_debounce_integration.py 전체 교체**

```python
# ingestion/tests/integration/test_debounce_integration.py
import asyncio

import pytest

DEBOUNCE_KEY = "debounce:test_doc_integration"
DEBOUNCE_TTL = 2


@pytest.fixture(autouse=True)
async def cleanup_debounce_key(redis_client):
    """각 테스트 후 debounce 키 삭제 (테스트 간 격리)."""
    yield
    await redis_client.delete(DEBOUNCE_KEY)


@pytest.mark.integration
async def test_debounce_first_call_returns_true(redis_client):
    result = await redis_client.set(DEBOUNCE_KEY, 1, ex=DEBOUNCE_TTL, nx=True)
    assert result is True


@pytest.mark.integration
async def test_debounce_second_call_returns_none(redis_client):
    await redis_client.set(DEBOUNCE_KEY, 1, ex=DEBOUNCE_TTL, nx=True)
    result = await redis_client.set(DEBOUNCE_KEY, 1, ex=DEBOUNCE_TTL, nx=True)
    assert result is None


@pytest.mark.integration
async def test_debounce_key_expires_and_resets(redis_client):
    await redis_client.set(DEBOUNCE_KEY, 1, ex=1, nx=True)
    await asyncio.sleep(1.1)
    result = await redis_client.set(DEBOUNCE_KEY, 1, ex=1, nx=True)
    assert result is True
```

- [ ] **Step 2: debounce 통합 테스트 실행**

```bash
pytest ingestion/tests/integration/test_debounce_integration.py -m integration -v
```

Expected:
```
PASSED test_debounce_first_call_returns_true
PASSED test_debounce_second_call_returns_none
PASSED test_debounce_key_expires_and_resets
```

- [ ] **Step 3: commit**

```bash
git add ingestion/tests/integration/test_debounce_integration.py
git commit -m "test(ingestion): debounce 통합 테스트 conftest redis_client fixture로 교체"
```

---

### Task 6: test_store_integration.py 리팩토링

**Files:**
- Modify: `ingestion/tests/integration/test_store_integration.py`

현재 파일은 로컬 `session` fixture를 정의해 스키마 생성과 세션을 직접 관리한다. conftest의 `db_session`으로 교체한다.

- [ ] **Step 1: test_store_integration.py 전체 교체**

```python
# ingestion/tests/integration/test_store_integration.py
from datetime import datetime

import pytest
from sqlalchemy import select

from models import Chunk, Document
from schemas import EmbeddedChunk, NormalizedDocument, TagResult
from store import upsert


def _make_doc(content: str = "hello") -> NormalizedDocument:
    return NormalizedDocument(
        doc_id="notion_test1",
        source="notion",
        source_url="http://example.com",
        title="Integration Test",
        content_markdown=content,
        author="user",
        created_at=datetime(2024, 1, 1),
        updated_at=datetime(2024, 1, 2),
    )


def _make_chunks(n: int = 3) -> list[EmbeddedChunk]:
    return [
        EmbeddedChunk(
            id=f"chunk_{i}",
            doc_id="notion_test1",
            chunk_index=i,
            text=f"text {i}",
            vector=[0.1] * 1536,
            content_hash=f"hash{i}",
        )
        for i in range(n)
    ]


@pytest.mark.integration
async def test_upsert_inserts_document_and_chunks(db_session):
    doc = _make_doc()
    chunks = _make_chunks(3)
    tags = TagResult(tags=["python", "test"], category="backend")

    await upsert(doc, chunks, tags, db_session)

    stored_doc = await db_session.get(Document, "notion_test1")
    assert stored_doc is not None
    assert stored_doc.title == "Integration Test"
    assert stored_doc.tags == ["python", "test"]
    assert stored_doc.chunk_count == 3

    result = await db_session.execute(select(Chunk).where(Chunk.doc_id == "notion_test1"))
    stored_chunks = result.scalars().all()
    assert len(stored_chunks) == 3


@pytest.mark.integration
async def test_upsert_replaces_existing_chunks(db_session):
    doc = _make_doc()
    await upsert(doc, _make_chunks(3), TagResult(tags=[], category=None), db_session)
    new_chunks = _make_chunks(2)
    await upsert(
        _make_doc(content="updated content"),
        new_chunks,
        TagResult(tags=[], category=None),
        db_session,
    )

    result = await db_session.execute(select(Chunk).where(Chunk.doc_id == "notion_test1"))
    stored_chunks = result.scalars().all()
    assert len(stored_chunks) == 2
```

- [ ] **Step 2: store 통합 테스트 실행**

```bash
pytest ingestion/tests/integration/test_store_integration.py -m integration -v
```

Expected:
```
PASSED test_upsert_inserts_document_and_chunks
PASSED test_upsert_replaces_existing_chunks
```

- [ ] **Step 3: ingestion 통합 테스트 전체 실행**

```bash
pytest ingestion/tests/integration/ -m integration -v
```

Expected: 5개 테스트 모두 PASS

- [ ] **Step 4: commit**

```bash
git add ingestion/tests/integration/test_store_integration.py
git commit -m "test(ingestion): store 통합 테스트 conftest db_session fixture로 교체"
```

---

### Task 7: pyproject.toml markers 설명 업데이트

**Files:**
- Modify: `pyproject.toml`

- [ ] **Step 1: integration marker 설명 수정**

`pyproject.toml`의 `markers` 섹션에서:

```toml
# 변경 전
"integration: marks tests as integration tests (requires external services)",

# 변경 후
"integration: marks tests as integration tests (requires Docker)",
```

- [ ] **Step 2: 전체 통합 테스트 실행으로 최종 검증**

```bash
pytest -m integration -v
```

Expected:
```
PASSED webhook/tests/integration/test_redis_integration.py::test_redis_connection
PASSED webhook/tests/integration/test_redis_integration.py::test_redis_stream_publish
PASSED ingestion/tests/integration/test_debounce_integration.py::test_debounce_first_call_returns_true
PASSED ingestion/tests/integration/test_debounce_integration.py::test_debounce_second_call_returns_none
PASSED ingestion/tests/integration/test_debounce_integration.py::test_debounce_key_expires_and_resets
PASSED ingestion/tests/integration/test_store_integration.py::test_upsert_inserts_document_and_chunks
PASSED ingestion/tests/integration/test_store_integration.py::test_upsert_replaces_existing_chunks
```

- [ ] **Step 3: 단위 테스트가 컨테이너 없이 동작하는지 확인**

```bash
pytest -m unit -v
```

Expected: 모든 단위 테스트 PASS, Docker 없이 동작

- [ ] **Step 4: commit**

```bash
git add pyproject.toml
git commit -m "test: integration marker 설명에 requires Docker 명시"
```
