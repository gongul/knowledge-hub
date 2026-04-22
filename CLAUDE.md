# CLAUDE.md

## 프로젝트 개요

Knowledge Hub — Notion/GitHub 변경 이벤트를 실시간 수집하고 RAG 파이프라인으로 팀 지식을 자연어 질의응답하는 시스템.

## 아키텍처 (필수 이해사항)

세 개의 **완전히 독립적인** Python 서비스로 구성된다. 서비스 간 Python 임포트는 **절대 없다**. `shared/` 패키지도 없다.

| 서비스 | 역할 | 포트 | DB 접근 |
|--------|------|------|---------|
| `webhook/` | Webhook 수신 → Redis Streams 발행 | 8001 | **없음** (models.py, database.py 불필요) |
| `ingestion/` | 큐 소비 → fetch → chunk → embed → DB 저장 | Worker | 있음 (쓰기) |
| `query/` | 질의 → 하이브리드 검색 → LLM 합성 → 응답 | 8002 | 있음 (읽기) |

**코드 중복은 의도적이다**: `models.py`, `database.py`, `config.py`가 `ingestion/`과 `query/`에 각각 존재한다. 같은 DB 테이블을 보지만 각자의 관점(쓰기 vs 읽기)에서 정의하며, 독립 배포가 더 중요하다. 절대 공유 모듈로 추출하지 않는다.

## 스킬 참조 (작업 전 반드시 읽기)

| 작업 영역 | 참조 파일 |
|-----------|----------|
| 전체 구조 | `.claude/skills/knowledge-hub/references/architecture.md` |
| webhook/ | `.claude/skills/knowledge-hub/references/ingestion.md` ("Webhook 수신" 섹션) |
| ingestion/ | `.claude/skills/knowledge-hub/references/ingestion.md` ("전처리 파이프라인" 섹션) |
| query/ | `.claude/skills/knowledge-hub/references/query-pipeline.md` |
| DB 스키마·마이그레이션 | `.claude/skills/knowledge-hub/references/storage.md` |
| 설정·환경변수·배포 | `.claude/skills/knowledge-hub/references/operations.md` |

## 임포트 규칙 (절대 위반 금지)

서비스 내부 **플랫 임포트만** 허용한다. 패키지 접두사를 붙이지 않는다.

```python
# CORRECT — 서비스 내부 플랫 임포트
from models import Document, Chunk
from config import settings
from database import get_session
from schemas import NormalizedDocument

# WRONG — 절대 하지 않는다
from ingestion.models import Document     # 패키지 접두사 금지
from shared.models import Document        # shared 패키지 없음
from webhook.config import settings       # 서비스 간 임포트 금지
```

## 기술 스택

- **Python 3.13+**, FastAPI, SQLAlchemy 2.0 (async), Alembic
- **PostgreSQL 16 + pgvector** (벡터 + 메타데이터 단일 DB)
- **Redis Streams** (webhook → ingestion 통신)
- **pydantic-settings v2**: 반드시 `model_config = SettingsConfigDict(env_file=".env")` 사용 (`class Config` 아님)
- 임베딩: OpenAI `text-embedding-3-small` (1536d)
- LLM: Claude Sonnet

## 로컬 실행

```bash
# 인프라
docker compose up -d postgres redis

# 각 서비스는 해당 디렉토리에서 독립 실행
cd webhook   && uvicorn main:app --reload --port 8001
cd ingestion && python -m main
cd query     && uvicorn main:app --reload --port 8002
```

## DB 마이그레이션

- `ingestion/models.py`가 Alembic 마이그레이션의 **유일한 소스**이다.
- `query/models.py`는 동일 테이블의 읽기 전용 복사본이며, 마이그레이션에 영향을 주지 않는다.

```bash
alembic upgrade head
```

## 테스트

```bash
pytest -m unit                 # 단위 테스트 (Docker 없음)
pytest -m integration          # 통합 테스트 (Docker 필요, 컨테이너 자동 기동/정리)
pytest tests/e2e -v            # E2E 테스트 (전체 파이프라인)

# 디버깅용 (선택)
docker-compose -f docker-compose.test.yml up -d && pytest -m integration
```

테스트 디렉토리 구조는 3계층으로 분리:
- `{service}/tests/unit/` - 단위 테스트 (외부 의존성 mock)
- `{service}/tests/integration/` - 통합 테스트 (실제 Redis/DB)
- `tests/e2e/` - E2E 테스트 (전체 파이프라인)

### 통합 테스트 규칙 (testcontainers)

**1. 루트 `conftest.py` 절대 전체 교체 금지**
`pytest_pycollect_makemodule` / `pytest_runtest_setup` 훅이 서비스 간 sys.path 충돌을 막는다. fixture 추가 시 파일 끝에 **append만** 한다.

**2. Fixture 계층 엄수**
- 루트 `conftest.py`: `redis_container`, `postgres_container`, `redis_url`, `postgres_url` (scope=session)
- 서비스별 `conftest.py`: `redis_client`, `db_session` (scope=function, 루트 URL fixture 주입받음)
- 컨테이너는 `-m integration` 실행 시에만 pytest lazy evaluation으로 기동된다.

**3. DB 테스트 격리: rollback 금지, DELETE 사용**
테스트가 `await session.commit()`을 호출한 이후에는 `rollback()`이 효과 없다. `db_session` fixture teardown에서 `DELETE FROM` 으로 정리한다.

**테스트 상세**:
- 구조: `docs/superpowers/specs/2026-04-16-test-structure-design.md`
- testcontainers 설계: `docs/superpowers/specs/2026-04-22-testcontainers-integration-design.md`
- testcontainers 구현 계획: `docs/superpowers/plans/2026-04-22-testcontainers-integration.md`

## 핵심 설계 원칙

1. **소스 무관 파이프라인**: 정규화(`NormalizedDocument`) 이후의 모든 처리는 데이터 소스를 모른다. 새 소스 추가 시 fetcher + normalizer만 구현.
2. **점진적 고도화**: MVP(pgvector, 기본 검색) → Phase 2(하이브리드 + Re-ranking) → Phase 3(HyDE, 멀티턴, Qdrant).
3. **Hallucination 구조적 방지**: 프롬프트에 "컨텍스트에 없는 내용 답변 금지" 반드시 명시. 출처 없는 답변은 경고 표시.
4. **관찰 가능성 우선**: `query_logs`, `ingestion_logs`를 Day 1부터 구축.

## 서비스별 주의사항

### webhook/

- DB 접근 **없음** — `models.py`, `database.py` 만들지 않는다
- 서명 검증 필수 (GitHub: HMAC-SHA256, Notion: 요청 서명)
- 3초 이내 200 응답, 실제 처리는 Redis Streams에 위임
- 의미 없는 이벤트(Notion property 변경만 있는 업데이트)는 큐에 넣지 않는다

### ingestion/

- `fetchers/base.py`의 `BaseFetcher` ABC를 상속 구현
- 콘텐츠 해시로 변경 여부 확인 후 스킵
- Debounce: 5분 내 동일 doc_id 이벤트 중복 처리 방지
- `ingestion/models.py`가 Alembic 마이그레이션 소스

### query/

- 하이브리드 검색: 벡터 0.7 + 키워드 FTS 0.3
- SQL 필터 조건은 반드시 **파라미터화** (f-string 보간 금지 — SQL injection 방지)
- `query/models.py`는 ingestion과 동일 테이블을 참조하되 독립 파일로 유지

