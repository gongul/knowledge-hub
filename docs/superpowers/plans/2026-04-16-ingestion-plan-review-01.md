# Ingestion 구현 계획 — 1차 검토: 코드 퀄리티

**날짜**: 2026-04-16  
**검토 대상**: `docs/superpowers/plans/2026-04-16-ingestion.md`  
**검토 회차**: 1차 — 코드 퀄리티 (가독성, 표준 준수, 임포트, 타입 안전성)

---

## 요약

| 심각도 | 건수 |
|--------|------|
| CRITICAL | 1 |
| HIGH | 4 |
| MEDIUM | 3 |
| LOW | 2 |

---

## 이슈 목록

---

### CQ-01 [CRITICAL] `sa_text` 미임포트 — 통합 테스트 즉시 실패

**위치**: `ingestion/tests/integration/test_store_integration.py`

```python
# 문제: sa_text 사용하지만 임포트 없음
await conn.execute(sa_text("CREATE EXTENSION IF NOT EXISTS vector"))
```

`sa_text`가 임포트되지 않아 통합 테스트 수집(collection) 단계에서 `NameError`로 즉시 실패한다.

**수정**:
```python
from sqlalchemy import text as sa_text
```

---

### CQ-02 [HIGH] `datetime.utcnow` Python 3.12+ 에서 Deprecated

**위치**: `ingestion/models.py` (3곳), `ingestion/store.py` (2곳)

```python
# 문제: Python 3.13 프로젝트에서 deprecated API 사용
indexed_at = Column(DateTime, default=datetime.utcnow)   # models.py
created_at = Column(DateTime, default=datetime.utcnow)   # Chunk, IngestionLog
indexed_at=datetime.utcnow(),                            # store.py values()
"indexed_at": datetime.utcnow(),                         # store.py set_{}
```

Python 3.12에서 `DeprecationWarning`, Python 3.14에서 제거 예정.

**수정 — 서버 사이드 default 권장**:
```python
from sqlalchemy import func

# models.py
indexed_at = Column(DateTime, server_default=func.now())
created_at = Column(DateTime, server_default=func.now())

# store.py — 서버 사이드로 위임하거나 timezone-aware datetime 사용
from datetime import datetime, timezone
indexed_at=datetime.now(timezone.utc).replace(tzinfo=None),
```

---

### CQ-03 [HIGH] 모듈 임포트 시 API 클라이언트 초기화 — 테스트 환경 취약

**위치**: `ingestion/embedder.py`, `ingestion/tagger.py`

```python
# embedder.py — 모듈 임포트 시 settings.openai_api_key 조회
_client = AsyncOpenAI(api_key=settings.openai_api_key)

# tagger.py — 모듈 임포트 시 settings.anthropic_api_key 조회
_client = AsyncAnthropic(api_key=settings.anthropic_api_key)
```

`.env` 파일 없이 `pytest` 실행 시 `ValidationError`로 모든 테스트가 실패한다. `unittest.mock.patch`로 `_client`를 교체하더라도 모듈 임포트 자체가 실패한다.

**수정 — 지연 초기화(Lazy init)**:
```python
# embedder.py
_client: AsyncOpenAI | None = None

def _get_client() -> AsyncOpenAI:
    global _client
    if _client is None:
        _client = AsyncOpenAI(api_key=settings.openai_api_key)
    return _client

@retry(...)
async def _embed_batch(chunks: list[ChunkData]) -> list[EmbeddedChunk]:
    response = await _get_client().embeddings.create(...)
```

또는 테스트용 `.env.test` + `pytest-env` 조합을 사용하고 이를 CLAUDE.md에 명시.

---

### CQ-04 [HIGH] `pipeline.py` 반환 타입 불일치 — `result` None 반환 가능

**위치**: `ingestion/pipeline.py`

```python
result: PipelineResult | None = None
...
return result  # 함수 끝
```

함수 시그니처는 `-> PipelineResult`이지만 `result`가 `None`인 채로 반환될 수 있는 코드 구조. `finally` 블록에서 예외가 발생하고 `result`가 미할당인 경우.

**수정**:
```python
# result 초기화를 error 상태로
result: PipelineResult = PipelineResult(doc_id=event.get("doc_id", "unknown"), status="error")
```

또는 반환 타입을 `PipelineResult | None`으로 명시하고 호출자에서 처리.

---

### CQ-05 [HIGH] `models.py` — `EMBEDDING_DIMENSION`이 pydantic-settings를 우회

**위치**: `ingestion/models.py`

```python
import os
EMBEDDING_DIMENSION = int(os.getenv("EMBEDDING_DIMENSION", "1536"))
```

같은 프로젝트 내에 `settings.embedding_dimension`이 이미 있는데 `os.getenv`를 직접 사용. `.env` 파일 값이 `models.py`에 반영되지 않을 수 있음 (pydantic-settings는 dotenv를 처리하지만 `os.getenv`는 이미 로드된 환경변수만 읽음).

**수정**:
```python
# models.py 상단
from config import settings  # flat import OK (서비스 내부)

EMBEDDING_DIMENSION = settings.embedding_dimension
```

단, 순환 임포트가 없는지 확인 필요 (`config.py`가 `models.py`를 임포트하지 않음 — 없음).

---

### CQ-06 [MEDIUM] `pipeline.py` — `run()` 매개변수 타입 힌트 누락

**위치**: `ingestion/pipeline.py`

```python
async def run(self, fetcher, event: dict) -> PipelineResult:
```

`fetcher`의 타입 힌트가 없다. `BaseFetcher`를 임포트해서 명시해야 한다.

**수정**:
```python
from fetchers.base import BaseFetcher

async def run(self, fetcher: BaseFetcher, event: dict) -> PipelineResult:
```

---

### CQ-07 [MEDIUM] `worker.py` — `_select_fetcher` 반환 타입 힌트 누락

**위치**: `ingestion/worker.py`

```python
def _select_fetcher(source: str, client: httpx.AsyncClient):
```

반환 타입이 없어 정적 분석 도구(mypy, ruff)에서 경고 발생.

**수정**:
```python
from fetchers.base import BaseFetcher

def _select_fetcher(source: str, client: httpx.AsyncClient) -> BaseFetcher:
```

---

### CQ-08 [MEDIUM] `alembic.ini` — 로컬 DB URL 하드코딩

**위치**: `alembic.ini`

```ini
sqlalchemy.url = postgresql+asyncpg://khub:khub_local@localhost:5432/knowledge_hub
```

개발/스테이징/운영 환경에서 각기 다른 DB URL이 필요한데 파일에 하드코딩됨. `.env`와 분리되어 있어 `alembic upgrade head` 시 항상 로컬 DB를 바라봄.

**수정** — `alembic/env.py`에서 settings 읽기:
```python
# alembic/env.py
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "ingestion"))

from config import settings

# online 모드에서 settings.database_url 사용
url = settings.database_url
```

`alembic.ini`의 `sqlalchemy.url`은 오프라인 모드 fallback으로만 사용하거나 `%(DATABASE_URL)s` interpolation 사용:
```ini
sqlalchemy.url = %(DATABASE_URL)s
```

---

### CQ-09 [LOW] `tagger.py` — `_parse_dt` 함수 중복

`fetchers/notion.py`와 `fetchers/github.py`에 동일한 `_parse_dt` 함수가 중복 정의됨. 서비스 간 공유 모듈은 금지이지만 같은 `ingestion/` 서비스 내에서의 중복은 `fetchers/base.py`나 별도 `_datetime.py`로 추출 가능.

**수정**:
```python
# ingestion/fetchers/_utils.py
from datetime import datetime, timezone

def parse_iso_dt(iso: str) -> datetime:
    if not iso:
        return datetime.now(timezone.utc).replace(tzinfo=None)
    dt = datetime.fromisoformat(iso.replace("Z", "+00:00"))
    return dt.astimezone(timezone.utc).replace(tzinfo=None)
```

---

### CQ-10 [LOW] `chunker.py` — `_MIN_TOKENS = 100` 설정 미노출

청크 병합 기준 토큰 수가 하드코딩되어 있어 테스트에서 오버라이드 불가. 테스트에서 `max_tokens` 파라미터는 가능하지만 `_MIN_TOKENS`는 불가능.

**수정 방향**: `chunk()` 함수의 파라미터로 추출하거나 `settings.chunker_min_tokens`로 이동.

---

## 수정 우선순위

| 우선순위 | 이슈 | 이유 |
|---------|------|------|
| 즉시 수정 | CQ-01 | 통합 테스트 실행 불가 |
| 즉시 수정 | CQ-03 | 단위 테스트 환경 구성 불가 |
| 다음 스프린트 | CQ-02, CQ-04, CQ-05 | Python 3.13 호환성 및 타입 안전성 |
| 계획 시 반영 | CQ-06, CQ-07, CQ-08 | 정적 분석 및 환경 관리 |
| 여유 시 | CQ-09, CQ-10 | 유지보수성 개선 |
