# 테스트 구조 설계

**날짜**: 2026-04-16
**버전**: 1.0

---

## 1. 개요

Knowledge Hub 프로젝트의 테스트를 **3계층 구조** (단위 → 통합 → E2E)로 재구성하고, 로컬/CI 환경에서 각각 최적화된 실행 방식을 제공한다.

---

## 2. 테스트 3계층 정의

### 2.1 단위 테스트 (Unit Test)

**정의**: 외부 의존성이 없는 테스트. 모든 외부 리소스(DB, Redis, HTTP API)는 mock/stub으로 대체.

**목적**:
- 함수/클래스 로직 검증
- 빠른 피드백 루프
- 격리된 실패 원인 파악

**위치**: `{service}/tests/unit/`

**실행 조건**: 외부 의존성 없음 (어디서든 실행 가능)

---

### 2.2 통합 테스트 (Integration Test)

**정의**: 외부 의존성(Redis, PostgreSQL)을 실제로 사용하는 테스트.

**목적**:
- 실제 리소스와의 통신 검증
- ORM 쿼리, 연결 풀 검증
- 서비스별 경계 테스트

**위치**: `{service}/tests/integration/`

**실행 조건**:
- **로컬**: `docker-compose.test.yml`로 Redis(6380), PostgreSQL(5433) 실행
- **CI**: Testcontainers가 컨테이너를 자동 관리

---

### 2.3 E2E 테스트 (End-to-End Test)

**정의**: 전체 파이프라인(webhook → ingestion → DB → query) 테스트.

**목적**:
- 시스템 간 상호작용 검증
- 실제 사용자 시나리오 시뮬레이션

**위치**: `tests/e2e/`

**실행 조건**:
- **로컬**: `docker-compose.test.yml` 사용
- **CI**: Testcontainers 사용

---

## 3. 디렉토리 구조

```
knowledge-hub/
├── webhook/
│   ├── tests/
│   │   ├── unit/                      # 단위 테스트
│   │   │   ├── conftest.py
│   │   │   ├── test_validators.py
│   │   │   ├── test_filters.py
│   │   │   ├── test_publishers.py
│   │   │   └── test_router.py
│   │   └── integration/               # 통합 테스트
│   │       ├── conftest.py
│   │       └── test_redis_integration.py
│
├── ingestion/
│   └── tests/
│       ├── unit/                      # 단위 테스트
│       └── integration/               # 통합 테스트 (DB, Redis)
│
├── query/
│   └── tests/
│       ├── unit/                      # 단위 테스트
│       └── integration/               # 통합 테스트 (DB)
│
└── tests/
    └── e2e/                           # E2E 테스트
        ├── conftest.py
        └── test_full_pipeline.py
```

---

## 4. 환경별 실행 방식

### 4.1 로컬 개발 환경

**docker-compose.test.yml 사용:**

```yaml
# docker-compose.test.yml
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

**실행 방법:**

```bash
# 테스트용 인프라 시작
docker-compose -f docker-compose.test.yml up -d

# 단위 테스트 (외부 의존성 없음)
pytest webhook/tests/unit/

# 통합 테스트 (실제 Redis/DB 사용)
pytest webhook/tests/integration/

# E2E 테스트
pytest tests/e2e/
```

---

### 4.2 CI 환경 (GitHub Actions)

**Testcontainers 사용:**

```python
# webhook/tests/integration/conftest.py
import os
import pytest
from testcontainers.redis import RedisContainer
from testcontainers.postgres import PostgresContainer

def _is_ci():
    return os.getenv("CI") is not None

@pytest.fixture(scope="session")
def redis_url():
    if _is_ci():
        # CI: Testcontainers로 자동 관리
        with RedisContainer() as redis:
            yield redis.get_connection_url()
    else:
        # 로컬: docker-compose.test.yml의 고정 포트
        yield "redis://localhost:6380"

@pytest.fixture(scope="session")
def postgres_url():
    if _is_ci():
        # CI: Testcontainers로 자동 관리
        with PostgresContainer("pgvector/pgvector:pg16") as pg:
            yield pg.get_connection_url()
    else:
        # 로컬: docker-compose.test.yml의 고정 포트
        yield "postgresql+asyncpg://test:test@localhost:5433/knowledge_hub_test"
```

---

## 5. 환경 탐지 전략

```python
# 공통 conftest.py 패턴
import os

def get_redis_url():
    if os.getenv("CI"):
        # CI: Testcontainers
        return os.getenv("REDIS_URL")
    else:
        # 로컬: 고정 포트
        return "redis://localhost:6380"

def get_postgres_url():
    if os.getenv("CI"):
        # CI: Testcontainers
        return os.getenv("DATABASE_URL")
    else:
        # 로컬: 고정 포트
        return "postgresql+asyncpg://test:test@localhost:5433/knowledge_hub_test"
```

---

## 6. 의존성 추가

```toml
# pyproject.toml
[project.optional-dependencies]
test = [
    "pytest>=8.0",
    "pytest-asyncio>=0.23",
    "pytest-cov>=4.0",
    "httpx>=0.27",
    "testcontainers[redis]>=4.0",     # CI 환경용
    "testcontainers[postgres]>=4.0", # CI 환경용
]
```

---

## 7. pytest 설정

```toml
# pyproject.toml
[tool.pytest.ini_options]
asyncio_mode = "auto"
testpaths = [
    "webhook/tests",
    "ingestion/tests",
    "query/tests",
    "tests/e2e",
]
```

---

## 8. 문서 업데이트 대상

1. **CLAUDE.md** - 테스트 구조 섹션 수정
2. **README.md** - 테스트 실행 방법 업데이트
3. **.claude/skills/knowledge-hub/SKILL.md** - 프로젝트 구조 섹션 수정
4. **.claude/skills/knowledge-hub/references/operations.md** - 테스트 실행 가이드 추가
5. **docs/superpowers/specs/2026-04-16-webhook-service-design.md** - 테스트 섹션 추가

---

## 9. 마이그레이션 계획

### 9.1 기존 테스트 파일 재배치

```
[삭제]
webhook/tests/           # 중복 제거

[이동]
tests/test_webhook/  →  webhook/tests/unit/
```

### 9.2 새로 생성할 파일

```
webhook/tests/integration/conftest.py
webhook/tests/integration/test_redis_integration.py
docker-compose.test.yml
tests/e2e/conftest.py
tests/e2e/test_full_pipeline.py
```

---

## 10. 성공 기준

- [ ] 단위 테스트: 모든 서비스 80%+ 커버리지
- [ ] 통합 테스트: 각 서비스 Redis/DB 연결 검증
- [ ] E2E 테스트: 전체 파이프라인 동작 검증
- [ ] 로컬/CI 환경 모두에서 테스트 실행 가능
