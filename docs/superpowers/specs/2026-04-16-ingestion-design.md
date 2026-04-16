# Ingestion 서비스 설계 스펙

**날짜**: 2026-04-16  
**범위**: `ingestion/` 서비스 — Redis Streams 소비 → Fetch → Chunk → Embed → Tag → DB 저장

---

## 1. 확정된 설계 조건

| 항목 | 결정 |
|------|------|
| 소스 | Notion + GitHub 동시 구현 |
| Tagger | 포함 (Claude API 기반 키워드·카테고리 추출) |
| Debounce | Redis 키 기반 (`debounce:{doc_id}`, TTL 300초) |
| API 클라이언트 | httpx 직접 호출 (SDK 없음) |
| 파이프라인 구조 | Fetcher Strategy 패턴 + 단순 순차 Pipeline |

---

## 2. 디렉토리 구조

```
ingestion/
├── main.py              # 엔트리포인트 — Redis Streams 폴링 루프
├── config.py            # 환경변수 (DB, Redis, API 키)
├── models.py            # SQLAlchemy: Document, Chunk, IngestionLog
├── database.py          # 비동기 DB 세션
├── schemas.py           # Pydantic: NormalizedDocument, Chunk, TagResult
├── worker.py            # Debounce 체크 + Fetcher 선택 + Pipeline 호출
├── pipeline.py          # Pipeline.run() — 단계 순서 고정
├── chunker.py           # 헤딩 기반 의미 단위 분할 + overlap
├── embedder.py          # OpenAI text-embedding-3-small 배치 호출
├── tagger.py            # Claude API 키워드·카테고리 추출
├── store.py             # DB upsert (기존 청크 삭제 → 새 청크 저장)
└── fetchers/
    ├── base.py          # BaseFetcher ABC
    ├── notion.py        # NotionFetcher (httpx + 재귀 블록 → Markdown)
    └── github.py        # GitHubFetcher (httpx + 댓글 결합)
```

### 파일별 단일 책임

| 파일 | 책임 | 외부 의존성 |
|------|------|------------|
| `main.py` | `XREADGROUP` 폴링, 종료 시그널 처리 | Redis |
| `worker.py` | Debounce 체크, Fetcher 선택, Pipeline 호출 | Redis, Pipeline |
| `pipeline.py` | 단계 순서 실행, content_hash 비교, IngestionLog 기록 | DB |
| `fetchers/notion.py` | Notion 블록 재귀 fetch → Markdown 변환 | Notion API (httpx) |
| `fetchers/github.py` | 이슈 본문 + 댓글 fetch → Markdown 결합 | GitHub API (httpx) |
| `chunker.py` | 헤딩 기준 분할, 1000 토큰 초과 시 문단 분할, 20% overlap | 없음 (순수 함수) |
| `embedder.py` | 청크 배치 임베딩 | OpenAI API |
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
[worker.py] Debounce 체크
  │  Redis GET debounce:{doc_id}
  │  ├─ 키 있음 → XACK 후 스킵
  │  └─ 없음 → SET debounce:{doc_id} EX 300
  │
  ▼
[worker.py] Fetcher 선택
  │  "notion" → NotionFetcher
  │  "github" → GitHubFetcher
  │
  ▼
[pipeline.py] Pipeline.run(event, fetcher)
  │
  ├─ 1. fetcher.fetch(event)        → NormalizedDocument
  ├─ 2. content_hash 비교           → 동일하면 조기 종료 (status: "skipped")
  ├─ 3. chunker.chunk(doc)          → list[Chunk]
  ├─ 4. embedder.embed(chunks)      → list[Chunk] (vector 채워진)
  ├─ 5. tagger.tag(doc)             → TagResult
  └─ 6. store.upsert(doc, chunks)   → DB 저장 + IngestionLog 기록
  │
  ▼
[main.py] XACK (처리 완료)
```

### 에러 처리

- fetch / embed / tag 실패 → IngestionLog에 에러 기록 → **XACK 하지 않음**
- Redis Streams `pending` 상태 유지 → 일정 시간 후 재전달 (자동 재시도)
- 3회 이상 실패 → Dead Letter Stream (`knowledge_hub_events_dlq`) 이동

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
    metadata: dict = field(default_factory=dict)
```

### Chunk (schemas.py)

```python
@dataclass(frozen=True)
class Chunk:
    id: str               # UUID
    doc_id: str
    chunk_index: int
    text: str
    vector: list[float] = field(default_factory=list)
```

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

### Pipeline (pipeline.py)

`chunker`, `embedder`, `tagger`는 모듈 레벨 함수이므로, Pipeline은 이들을 Protocol 타입의 callable로 주입받아 테스트 시 mock으로 교체할 수 있게 한다.

```python
from typing import Protocol

class ChunkFn(Protocol):
    def __call__(self, doc: NormalizedDocument, **kwargs) -> list[Chunk]: ...

class EmbedFn(Protocol):
    async def __call__(self, chunks: list[Chunk]) -> list[Chunk]: ...

class TagFn(Protocol):
    async def __call__(self, doc: NormalizedDocument) -> TagResult: ...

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
        db: AsyncSession,
    ) -> None: ...

    async def run(
        self,
        fetcher: BaseFetcher,
        event: dict,
    ) -> PipelineResult: ...
```

기본 사용 시 실제 함수를 주입한다:
```python
pipeline = Pipeline(
    chunk_fn=chunker.chunk,
    embed_fn=embedder.embed,
    tag_fn=tagger.tag,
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
) -> list[Chunk]: ...

# embedder.py — 배치로 API 호출 최소화
async def embed(chunks: list[Chunk]) -> list[Chunk]: ...

# tagger.py
async def tag(doc: NormalizedDocument) -> TagResult: ...
```

---

## 5. Chunker 알고리즘

1. Markdown 헤딩(`#`, `##`, `###`)을 기준으로 1차 분할
2. 분할된 섹션이 `max_tokens`(1000) 초과 시 문단(`\n\n`) 단위로 2차 분할
3. 각 청크에 앞 청크의 마지막 `overlap`(20%) 텍스트를 붙여 경계 정보 보존
4. `min_tokens`(100) 미만 청크는 이전 청크에 병합

---

## 6. Redis Streams 설정

```
Stream 이름:  knowledge_hub_events
Consumer Group: ingestion_group
Consumer 이름: worker-1

DLQ Stream:   knowledge_hub_events_dlq
최대 재시도:  3회 (XAUTOCLAIM으로 pending 처리)
```

- `XREADGROUP COUNT 10 BLOCK 5000` — 최대 10개씩, 5초 블로킹 폴링
- `XAUTOCLAIM` — 10분 이상 pending 메시지 자동 재할당

---

## 7. 환경변수 (config.py)

```python
class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env")

    # DB
    database_url: str                         # postgresql+asyncpg://...
    embedding_dimension: int = 1536

    # Redis
    redis_url: str = "redis://localhost:6379"

    # Notion
    notion_api_key: str
    notion_api_base: str = "https://api.notion.com/v1"

    # GitHub
    github_token: str
    github_api_base: str = "https://api.github.com"

    # OpenAI
    openai_api_key: str
    openai_embedding_model: str = "text-embedding-3-small"

    # Anthropic
    anthropic_api_key: str
    anthropic_model: str = "claude-sonnet-4-6"
```

---

## 8. 테스트 전략

### 단위 테스트 (`ingestion/tests/unit/`)

| 파일 | 검증 내용 |
|------|----------|
| `test_chunker.py` | 헤딩 기준 분할, 1000토큰 초과 문단 분할, 20% overlap, 100토큰 미만 병합 |
| `test_normalizer.py` | Notion 블록 → Markdown (중첩 블록, 테이블, 토글 등) |
| `test_pipeline.py` | content_hash 동일 시 skip, 에러 시 `status == "error"` |
| `test_tagger.py` | Claude 응답 파싱, 잘못된 JSON fallback |
| `test_worker.py` | Debounce 키 있을 때 스킵, 소스별 Fetcher 선택 |
| `test_fetchers.py` | `httpx.MockTransport`으로 Notion/GitHub API 응답 mock |

### 통합 테스트 (`ingestion/tests/integration/`)

| 파일 | 검증 내용 |
|------|----------|
| `test_store_integration.py` | Document + Chunk upsert, 기존 청크 삭제 후 재삽입 |
| `test_pipeline_integration.py` | Mock Fetcher + 실제 DB로 전체 파이프라인 실행 |
| `test_debounce_integration.py` | Redis TTL 기반 Debounce 동작 확인 |

**원칙:**
- `chunker.py` 등 순수 함수 — 외부 의존성 없이 완전 격리
- Fetcher — `httpx.MockTransport`으로 실제 API 호출 없이 검증
- Embedder / Tagger — `AsyncMock`으로 API 응답 고정
- 통합 테스트는 `@pytest.mark.integration` 마커로 분리

---

## 9. SQLAlchemy 모델 요약

`ingestion/models.py`가 Alembic 마이그레이션의 **유일한 소스**이다.

- `Document`: 문서 메타데이터 + `content_hash` (변경 감지)
- `Chunk`: 청크 텍스트 + `vector` (pgvector `Vector(1536)`)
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
