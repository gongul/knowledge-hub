# Testcontainers 통합 테스트 설계

**날짜:** 2026-04-22  
**범위:** 통합 테스트 한정 (E2E 제외)  
**상태:** 승인됨

---

## 배경

현재 통합 테스트는 `docker-compose.test.yml`로 고정 포트(Redis 6380, Postgres 5433)를 사전에 기동한 후 pytest를 실행하는 방식이다. `pyproject.toml`에 `testcontainers` 의존성은 이미 추가되어 있으나, 실제 사용은 `# 추후 구현`으로 남아 있다.

이 설계는 통합 테스트를 testcontainers 기반으로 전환해 `pytest -m integration` 한 명령으로 컨테이너 기동부터 테스트 실행, 정리까지 완결되도록 한다.

---

## 결정 사항

| 항목 | 결정 | 이유 |
|------|------|------|
| 컨테이너 수명 | session scope | 기동 비용 최소화, 실용적 절충 |
| fixture 위치 | 계층 분리 | 루트 = 컨테이너/URL, 서비스별 = 클라이언트/세션 |
| 조건부 기동 | pytest lazy fixture | 별도 로직 없이 마커로 자연 분리 |
| env var 전략 | fixture 직접 주입 | pydantic-settings import 시점 문제 회피 |
| docker-compose.test.yml | 보존 | 로컬 디버깅용 |

---

## 아키텍처

### Fixture 의존 그래프

```
redis_container (session)
    └── redis_url (session)
            └── redis_client (function) ← webhook, ingestion 통합 테스트

postgres_container (session)
    └── postgres_url (session)
            └── db_session (function) ← ingestion, query 통합 테스트
```

### 파일 구조

```
conftest.py                        # 컨테이너 + URL (session scope)
webhook/tests/conftest.py          # redis_client, test_client
ingestion/tests/conftest.py        # redis_client, db_session
query/tests/conftest.py            # db_session
```

---

## 상세 설계

### 루트 `conftest.py`

```python
import pytest
from testcontainers.redis import RedisContainer
from testcontainers.postgres import PostgresContainer

@pytest.fixture(scope="session")
def redis_container():
    with RedisContainer("redis:7") as container:
        yield container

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
def redis_url(redis_container):
    host = redis_container.get_container_host_ip()
    port = redis_container.get_exposed_port(6379)
    return f"redis://{host}:{port}"

@pytest.fixture(scope="session")
def postgres_url(postgres_container):
    host = postgres_container.get_container_host_ip()
    port = postgres_container.get_exposed_port(5432)
    return f"postgresql+asyncpg://test:test@{host}:{port}/knowledge_hub_test"
```

### `webhook/tests/conftest.py`

```python
import pytest
from redis.asyncio import Redis
from httpx import AsyncClient

@pytest.fixture
async def redis_client(redis_url):
    client = Redis.from_url(redis_url, decode_responses=True)
    yield client
    await client.aclose()

@pytest.fixture
async def test_client(redis_client):
    """FastAPI 앱 HTTP 레벨 통합 테스트용 클라이언트."""
    from main import app
    from dependencies import get_redis_client

    async def override_get_redis():
        yield redis_client  # 기존 클라이언트 재사용, 이중 생성 방지

    app.dependency_overrides[get_redis_client] = override_get_redis
    async with AsyncClient(app=app, base_url="http://test") as client:
        yield client
    app.dependency_overrides.clear()
```

기존 `_is_ci()` 분기 로직과 고정 포트 참조 제거.

### `ingestion/tests/conftest.py`

```python
import pytest
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
from sqlalchemy.orm import sessionmaker

@pytest.fixture
async def redis_client(redis_url):
    client = Redis.from_url(redis_url, decode_responses=True)
    yield client
    await client.aclose()

@pytest.fixture
async def db_session(postgres_url):
    engine = create_async_engine(postgres_url, pool_pre_ping=True)
    async_session = sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    async with async_session() as session:
        yield session
    await engine.dispose()
```

### `query/tests/conftest.py`

```python
import pytest
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
from sqlalchemy.orm import sessionmaker

@pytest.fixture
async def db_session(postgres_url):
    engine = create_async_engine(postgres_url, pool_pre_ping=True)
    async_session = sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    async with async_session() as session:
        yield session
    await engine.dispose()
```

---

## `pyproject.toml` 변경

markers 설명에 `requires Docker` 추가:

```toml
markers = [
    "e2e: marks tests as end-to-end (deselect with '-m \"not e2e\"')",
    "unit: marks tests as unit tests (fast, no external dependencies)",
    "integration: marks tests as integration tests (requires Docker)",
]
```

`env` 섹션의 `DATABASE_URL` / `REDIS_URL`은 unit 테스트용 더미값으로 유지. integration 테스트에서는 fixture가 URL을 직접 주입하므로 충돌 없음.

---

## 실행 방법

```bash
# 단위 테스트만 (컨테이너 없음)
pytest -m unit

# 통합 테스트만 (Docker 필요, 컨테이너 자동 기동/정리)
pytest -m integration

# 전체 (unit은 컨테이너 없이, integration만 기동)
pytest

# 기존 방식 (로컬 디버깅용, 보존)
docker-compose -f docker-compose.test.yml up -d
pytest -m integration
docker-compose -f docker-compose.test.yml down
```

---

## 범위 외

- **E2E 테스트**: 세 서비스 프로세스를 동시에 띄워야 하므로 별도 설계 필요. 현재 `pytest.skip` 상태로 보존.
- `docker-compose.test.yml`: 삭제하지 않음. 컨테이너 내부 상태를 직접 확인하는 디버깅 시나리오에서 유용.
