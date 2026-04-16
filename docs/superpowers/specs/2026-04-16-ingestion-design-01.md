# Ingestion 서비스 설계 스펙 — 1차 검토 (코드 퀄리티)

**날짜**: 2026-04-16  
**검토 회차**: 1차 — 코드 퀄리티  
**범위**: `ingestion/` 서비스 — Redis Streams 소비 → Fetch → Chunk → Embed → Tag → DB 저장

### 1차 검토에서 수정된 항목

| # | 이슈 | 수정 내용 |
|---|------|----------|
| 1 | `Chunk` 이름 충돌 (schemas vs models) | schema 측을 `ChunkData` / `EmbeddedChunk`로 분리 |
| 2 | `NormalizedDocument.metadata` 예약어 충돌 | `extra_metadata`로 rename |
| 3 | `Chunk.vector=[]` 의미 불명확 | `ChunkData`(벡터 없음) / `EmbeddedChunk`(벡터 필수)로 타입 분리 |
| 4 | `ChunkFn` Protocol `**kwargs` 타입 안전성 손실 | 실제 시그니처와 일치하도록 수정 |
| 5 | content_hash 계산 방식 미정의 | `sha256(content_markdown.encode()).hexdigest()` 명시 |
| 6 | Debounce TOCTOU 레이스 컨디션 | `SET NX EX` 원자적 명령으로 교체 |
| 7 | `StoreFn` Protocol 누락 | Pipeline에 `store_fn: StoreFn` 추가 |
| 8 | `test_normalizer.py` 대응 파일 없음 | `test_notion_fetcher.py` / `test_github_fetcher.py`로 분리 |
| 9 | Debounce 시 `doc_id` 추출 시점 불명확 | 이벤트 페이로드에서 직접 추출 규칙 명시 |
| 10 | `fetchers/__init__.py` 디렉토리 구조에서 누락 | 추가 |

---

## 1. 확정된 설계 조건

| 항목 | 결정 |
|------|------|
| 소스 | Notion + GitHub 동시 구현 |
| Tagger | 포함 (Claude API 기반 키워드·카테고리 추출) |
| Debounce | Redis 키 기반 (`debounce:{doc_id}`, TTL 300초, `SET NX EX` 원자적) |
| API 클라이언트 | httpx 직접 호출 (SDK 없음) |
| 파이프라인 구조 | Fetcher Strategy 패턴 + 단순 순차 Pipeline |

---

## 2. 디렉토리 구조

```
ingestion/
├── main.py              # 엔트리포인트 — Redis Streams 폴링 루프
├── config.py            # 환경변수 (DB, Redis, API 키)
├── models.py            # SQLAlchemy: Document, Chunk(ORM), IngestionLog
├── database.py          # 비동기 DB 세션
├── schemas.py           # dataclass: NormalizedDocument, ChunkData, EmbeddedChunk, TagResult
├── worker.py            # Debounce 체크 + Fetcher 선택 + Pipeline 호출
├── pipeline.py          # Pipeline.run() — 단계 순서 고정
├── chunker.py           # 헤딩 기반 의미 단위 분할 + overlap
├── embedder.py          # OpenAI text-embedding-3-small 배치 호출
├── tagger.py            # Claude API 키워드·카테고리 추출
├── store.py             # DB upsert (기존 청크 삭제 → 새 청크 저장)
└── fetchers/
    ├── __init__.py
    ├── base.py          # BaseFetcher ABC
    ├── notion.py        # NotionFetcher (httpx + 재귀 블록 → Markdown)
    └── github.py        # GitHubFetcher (httpx + 댓글 결합)
```

> `models.py`의 `Chunk`는 SQLAlchemy ORM 모델.  
> `schemas.py`의 `ChunkData` / `EmbeddedChunk`는 파이프라인 내부 순수 Python 데이터 클래스. 이름 충돌 없음.

### 파일별 단일 책임

| 파일 | 책임 | 외부 의존성 |
|------|------|------------|
| `main.py` | `XREADGROUP` 폴링, 종료 시그널 처리 | Redis |
| `worker.py` | Debounce 체크(`SET NX EX`), Fetcher 선택, Pipeline 호출 | Redis, Pipeline |
| `pipeline.py` | 단계 순서 실행, content_hash 비교, IngestionLog 기록 | DB |
| `fetchers/notion.py` | Notion 블록 재귀 fetch → Markdown 변환 | Notion API (httpx) |
| `fetchers/github.py` | 이슈 본문 + 댓글 fetch → Markdown 결합 | GitHub API (httpx) |
| `chunker.py` | 헤딩 기준 분할, 1000 토큰 초과 시 문단 분할, 20% overlap | 없음 (순수 함수) |
| `embedder.py` | `ChunkData` → `EmbeddedChunk` 배치 임베딩 | OpenAI API |
| `tagger.py` | 문서 → 키워드 5개 + 카테고리 | Anthropic API |
| `store.py` | 기존 청크 DELETE → Document UPSERT → Chunk INSERT | DB |

---

## 3. 데이터 흐름

```
Redis Streams (knowledge_hub_events)
  │
  ▼
[main.py] XREADGROUP 폴링
  │  group: ingestion_group / consumer: worker-1
  │
  ▼
[worker.py] doc_id 추출 (fetch 이전, 이벤트 페이로드에서 직접)
  │  source == "notion" → doc_id = f"notion_{payload['data']['id']}"
  │  source == "github" → doc_id = f"github_issue_{payload['issue']['id']}"
  │
  ▼
[worker.py] Debounce 체크 (원자적)
  │  SET debounce:{doc_id} 1 EX 300 NX
  │  ├─ 반환 None (키 이미 존재) → XACK 후 스킵
  │  └─ 반환 True (새로 설정됨) → 처리 진행
  │
  ▼
[worker.py] Fetcher 선택
  │  "notion" → NotionFetcher
  │  "github" → GitHubFetcher
  │
  ▼
[pipeline.py] Pipeline.run(event, fetcher)
  │
  ├─ 1. fetcher.fetch(event)                  → NormalizedDocument
  ├─ 2. content_hash 비교                     → 동일하면 조기 종료 (status: "skipped")
  │     hashlib.sha256(doc.content_markdown.encode()).hexdigest()
  ├─ 3. chunker.chunk(doc)                    → list[ChunkData]
  ├─ 4. embedder.embed(chunks)                → list[EmbeddedChunk]
  ├─ 5. tagger.tag(doc)                       → TagResult
  └─ 6. store.upsert(doc, embedded, tags, db) → DB 저장 + IngestionLog 기록
  │
  ▼
[main.py] XACK (처리 완료)
```

### 에러 처리

- fetch / embed / tag 실패 → IngestionLog에 에러 기록 → **XACK 하지 않음**
- Redis Streams `pending` 상태 유지 → 일정 시간 후 재전달 (자동 재시도)
- 3회 이상 실패 → Dead Letter Stream (`knowledge_hub_events_dlq`) 이동
  - `XPENDING`으로 `delivery-count` 확인 후 판단

---

## 4. 핵심 인터페이스

### NormalizedDocument (schemas.py)

```python
@dataclass(frozen=True)
class NormalizedDocument:
    doc_id: str           # "notion_abc123" | "github_issue_456"
    source: str           # "notion" | "github"
    source_url: str
    title: str
    content_markdown: str
    author: str | None
    created_at: datetime
    updated_at: datetime
    extra_metadata: dict = field(default_factory=dict)
    # 'metadata'는 SQLAlchemy DeclarativeBase 예약어 → extra_metadata 사용
```

### ChunkData / EmbeddedChunk (schemas.py)

```python
@dataclass(frozen=True)
class ChunkData:
    """임베딩 전 순수 텍스트 청크 (chunker 출력)."""
    id: str               # UUID
    doc_id: str
    chunk_index: int
    text: str

@dataclass(frozen=True)
class EmbeddedChunk:
    """임베딩 완료된 청크 (embedder 출력). vector는 항상 존재."""
    id: str
    doc_id: str
    chunk_index: int
    text: str
    vector: list[float]   # 항상 1536차원, 빈 리스트 불허
```

> `ChunkData`와 `EmbeddedChunk`를 분리하는 이유:  
> `vector=[]` 인 "미완성 청크"가 파이프라인 후단으로 흘러들지 않도록 타입으로 강제.

### TagResult (schemas.py)

```python
@dataclass(frozen=True)
class TagResult:
    tags: list[str]       # 키워드 최대 5개
    category: str | None
```

### BaseFetcher (fetchers/base.py)

```python
class BaseFetcher(ABC):
    def __init__(self, client: httpx.AsyncClient) -> None: ...

    @abstractmethod
    async def fetch(self, event_payload: dict) -> NormalizedDocument: ...
```

### Pipeline Protocols & 인터페이스 (pipeline.py)

```python
from typing import Protocol

class ChunkFn(Protocol):
    def __call__(
        self,
        doc: NormalizedDocument,
        max_tokens: int = 1000,
        overlap: float = 0.2,
    ) -> list[ChunkData]: ...

class EmbedFn(Protocol):
    async def __call__(self, chunks: list[ChunkData]) -> list[EmbeddedChunk]: ...

class TagFn(Protocol):
    async def __call__(self, doc: NormalizedDocument) -> TagResult: ...

class StoreFn(Protocol):
    async def __call__(
        self,
        doc: NormalizedDocument,
        chunks: list[EmbeddedChunk],
        tags: TagResult,
        db: AsyncSession,
    ) -> None: ...

@dataclass(frozen=True)
class PipelineResult:
    doc_id: str
    status: Literal["processed", "skipped", "error"]
    chunk_count: int = 0
    error: str | None = None

class Pipeline:
    def __init__(
        self,
        chunk_fn: ChunkFn,
        embed_fn: EmbedFn,
        tag_fn: TagFn,
        store_fn: StoreFn,
        db: AsyncSession,
    ) -> None: ...

    async def run(
        self,
        fetcher: BaseFetcher,
        event: dict,
    ) -> PipelineResult: ...
```

기본 사용:
```python
pipeline = Pipeline(
    chunk_fn=chunker.chunk,
    embed_fn=embedder.embed,
    tag_fn=tagger.tag,
    store_fn=store.upsert,
    db=session,
)
```

### 함수 시그니처

```python
# chunker.py
def chunk(
    doc: NormalizedDocument,
    max_tokens: int = 1000,
    overlap: float = 0.2,
) -> list[ChunkData]: ...

# embedder.py — 배치로 API 호출 최소화
async def embed(chunks: list[ChunkData]) -> list[EmbeddedChunk]: ...

# tagger.py
async def tag(doc: NormalizedDocument) -> TagResult: ...

# store.py
async def upsert(
    doc: NormalizedDocument,
    chunks: list[EmbeddedChunk],
    tags: TagResult,
    db: AsyncSession,
) -> None: ...
```

---

## 5. Chunker 알고리즘

1. Markdown 헤딩(`#`, `##`, `###`)을 기준으로 1차 분할
2. 분할된 섹션이 `max_tokens`(1000) 초과 시 문단(`\n\n`) 단위로 2차 분할
3. 각 청크에 앞 청크의 마지막 `overlap`(20%) 텍스트를 붙여 경계 정보 보존
4. `min_tokens`(100) 미만 청크는 이전 청크에 병합

> 토큰 수 근사: `len(text.split())`으로 단어 수 기반 추정.  
> 정확도가 필요하면 `tiktoken` (cl100k_base 인코더) 사용.

---

## 6. Redis Streams 설정

```
Stream 이름:     knowledge_hub_events
Consumer Group:  ingestion_group
Consumer 이름:   worker-1

DLQ Stream:      knowledge_hub_events_dlq
최대 재시도:     3회 (delivery-count >= 3 시 DLQ 이동)
```

- `XREADGROUP COUNT 10 BLOCK 5000` — 최대 10개씩, 5초 블로킹 폴링
- `XAUTOCLAIM min-idle-time=600000` — 10분 이상 pending 메시지 자동 재할당
- Debounce: `SET debounce:{doc_id} 1 EX 300 NX` — 원자적, TOCTOU 없음

---

## 7. 환경변수 (config.py)

```python
class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env")

    database_url: str
    embedding_dimension: int = 1536
    redis_url: str = "redis://localhost:6379"
    notion_api_key: str
    notion_api_base: str = "https://api.notion.com/v1"
    github_token: str
    github_api_base: str = "https://api.github.com"
    openai_api_key: str
    openai_embedding_model: str = "text-embedding-3-small"
    anthropic_api_key: str
    anthropic_model: str = "claude-sonnet-4-6"
```

---

## 8. 테스트 전략

### 단위 테스트 (`ingestion/tests/unit/`)

| 파일 | 검증 내용 |
|------|----------|
| `test_chunker.py` | 헤딩 기준 분할, 1000토큰 초과 문단 분할, 20% overlap, 100토큰 미만 병합 |
| `test_notion_fetcher.py` | Notion 블록 → Markdown (중첩 블록, 테이블, 토글), `httpx.MockTransport` |
| `test_github_fetcher.py` | 이슈 본문 + 댓글 결합, `httpx.MockTransport` |
| `test_pipeline.py` | content_hash 동일 시 skip, 에러 시 `status == "error"`, `StoreFn` mock |
| `test_tagger.py` | Claude 응답 파싱, 잘못된 JSON → `TagResult(tags=[], category=None)` fallback |
| `test_worker.py` | `SET NX` 반환 None 시 스킵, 소스별 Fetcher 선택 |

### 통합 테스트 (`ingestion/tests/integration/`)

| 파일 | 검증 내용 |
|------|----------|
| `test_store_integration.py` | Document + EmbeddedChunk upsert, 기존 청크 삭제 후 재삽입 |
| `test_pipeline_integration.py` | Mock Fetcher + 실제 DB로 전체 파이프라인 실행 |
| `test_debounce_integration.py` | `SET NX EX` Debounce 동작, TTL 만료 후 재처리 확인 |

**원칙:**
- `chunker.py` 순수 함수 — 외부 의존성 없이 완전 격리
- Fetcher — `httpx.MockTransport`으로 실제 API 호출 없이 검증
- Embedder / Tagger — `AsyncMock`으로 API 응답 고정
- 통합 테스트는 `@pytest.mark.integration` 마커로 분리

---

## 9. SQLAlchemy 모델 요약

`ingestion/models.py`가 Alembic 마이그레이션의 **유일한 소스**이다.

- `Document`: 문서 메타데이터 + `content_hash` (SHA-256 hex, 64자)
- `Chunk` (ORM): 청크 텍스트 + `vector` (pgvector `Vector(1536)`) — `schemas.ChunkData`와 이름 다름
- `IngestionLog`: 처리 이력 (성공/실패/소요시간)

상세 스키마는 `.claude/skills/knowledge-hub/references/storage.md` 참조.

---

## 10. 구현 순서 (권장)

1. `config.py`, `models.py`, `database.py`, `schemas.py` — 기반 레이어
2. `chunker.py` + 단위 테스트 — 순수 함수라 가장 먼저 완성 가능
3. `fetchers/base.py`, `fetchers/notion.py`, `fetchers/github.py` + 단위 테스트
4. `embedder.py`, `tagger.py`, `store.py`
5. `pipeline.py` + 단위 테스트
6. `worker.py`, `main.py`
7. 통합 테스트
