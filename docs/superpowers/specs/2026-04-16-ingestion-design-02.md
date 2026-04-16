# Ingestion 서비스 설계 스펙 — 2차 검토 (설계 오류)

**날짜**: 2026-04-16  
**검토 회차**: 2차 — 설계 오류  
**범위**: `ingestion/` 서비스 — Redis Streams 소비 → Fetch → Chunk → Embed → Tag → DB 저장

### 2차 검토에서 수정된 항목

| # | 이슈 | 수정 내용 |
|---|------|----------|
| 1 | `Pipeline`이 `AsyncSession`을 직접 보유 — 세션 재사용으로 stale connection 위험 | `async_sessionmaker`를 주입, `run()`마다 새 세션 생성 |
| 2 | `httpx.AsyncClient` 라이프사이클 책임 미정의 — connection pool 누수 위험 | `main.py`에서 단일 shared client 생성·종료, context manager로 관리 명시 |
| 3 | DLQ 이동 메커니즘 누락 — delivery-count 확인 후 이동 방법이 없음 | `XADD dlq_stream + XACK original_stream` 흐름을 `main.py`에 명시 |
| 4 | `store.py` 트랜잭션 경계 미정의 — 3단계 조작이 부분 실패 시 데이터 불일치 가능 | 단일 DB 트랜잭션 (`async with db.begin()`) 내 실행 명시 |
| 5 | `content_hash` 비교 시 신규 Document 케이스 미처리 | DB에 Document가 없으면 hash 비교 없이 처리 진행으로 명시 |
| 6 | Consumer 이름 `worker-1` 하드코딩 — 수평 확장 시 이름 충돌 | `socket.gethostname()` 또는 `settings.consumer_name` 환경변수로 교체 |
| 7 | Consumer Group 생성 책임 미정의 — `XGROUP CREATE`가 없으면 `XREADGROUP` 실패 | `main.py` 시작 시 `XGROUP CREATE ... MKSTREAM` 실행 명시 |
| 8 | `embed`와 `tag`가 순차 실행 — 두 단계는 독립적이므로 불필요한 직렬화 | `asyncio.gather(embed_fn(chunks), tag_fn(doc))`로 병렬 처리 |

---

## 1. 확정된 설계 조건

| 항목 | 결정 |
|------|------|
| 소스 | Notion + GitHub 동시 구현 |
| Tagger | 포함 (Claude API 기반 키워드·카테고리 추출) |
| Debounce | Redis 키 기반 (`debounce:{doc_id}`, TTL 300초, `SET NX EX` 원자적) |
| API 클라이언트 | httpx 직접 호출 (SDK 없음), 단일 shared AsyncClient |
| 파이프라인 구조 | Fetcher Strategy 패턴 + 단순 순차 Pipeline (embed/tag만 병렬) |

---

## 2. 디렉토리 구조

```
ingestion/
├── main.py              # 엔트리포인트 — Redis Streams 폴링 루프
├── config.py            # 환경변수 (DB, Redis, API 키)
├── models.py            # SQLAlchemy: Document, Chunk(ORM), IngestionLog
├── database.py          # 비동기 DB 세션 + async_sessionmaker
├── schemas.py           # dataclass: NormalizedDocument, ChunkData, EmbeddedChunk, TagResult
├── worker.py            # Debounce 체크 + Fetcher 선택 + Pipeline 호출
├── pipeline.py          # Pipeline.run() — 단계 순서 고정
├── chunker.py           # 헤딩 기반 의미 단위 분할 + overlap
├── embedder.py          # OpenAI text-embedding-3-small 배치 호출
├── tagger.py            # Claude API 키워드·카테고리 추출
├── store.py             # DB upsert (기존 청크 삭제 → 새 청크 저장), 단일 트랜잭션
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
| `main.py` | `XREADGROUP` 폴링, Consumer Group 생성, DLQ 이동, 종료 시그널 처리 | Redis |
| `worker.py` | Debounce 체크(`SET NX EX`), Fetcher 선택, Pipeline 호출 | Redis, Pipeline |
| `pipeline.py` | 단계 순서 실행, content_hash 비교, IngestionLog 기록 | DB (sessionmaker) |
| `fetchers/notion.py` | Notion 블록 재귀 fetch → Markdown 변환 | Notion API (httpx) |
| `fetchers/github.py` | 이슈 본문 + 댓글 fetch → Markdown 결합 | GitHub API (httpx) |
| `chunker.py` | 헤딩 기준 분할, 1000 토큰 초과 시 문단 분할, 20% overlap | 없음 (순수 함수) |
| `embedder.py` | `ChunkData` → `EmbeddedChunk` 배치 임베딩 | OpenAI API |
| `tagger.py` | 문서 → 키워드 5개 + 카테고리 | Anthropic API |
| `store.py` | 단일 트랜잭션 내: 기존 청크 DELETE → Document UPSERT → Chunk INSERT | DB |

---

## 3. 데이터 흐름

```
Redis Streams (knowledge_hub_events)
  │
  ▼
[main.py] 시작 시 Consumer Group 생성
  │  XGROUP CREATE knowledge_hub_events ingestion_group $ MKSTREAM
  │  (이미 존재하면 BUSYGROUP 오류 무시)
  │
  ▼
[main.py] XREADGROUP 폴링
  │  group: ingestion_group / consumer: {hostname}
  │  COUNT 10 BLOCK 5000
  │
  ▼  delivery-count >= 3?
  │  ├─ YES → XADD knowledge_hub_events_dlq + XACK (DLQ 이동)
  │  └─ NO  → worker 처리로 전달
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
  │  "notion" → NotionFetcher(shared_client)
  │  "github" → GitHubFetcher(shared_client)
  │
  ▼
[pipeline.py] Pipeline.run(event, fetcher)
  │  (매 run() 호출마다 sessionmaker로 새 AsyncSession 생성)
  │
  ├─ 1. fetcher.fetch(event)                  → NormalizedDocument
  ├─ 2. content_hash 비교
  │     DB에 Document 없음 → 처리 진행 (신규 문서)
  │     DB에 Document 있음 → sha256 비교 → 동일하면 "skipped", 다르면 진행
  ├─ 3. chunker.chunk(doc)                    → list[ChunkData]
  ├─ 4+5. asyncio.gather(                     ← 독립 단계 병렬 실행
  │        embedder.embed(chunks),            → list[EmbeddedChunk]
  │        tagger.tag(doc),                   → TagResult
  │       )
  └─ 6. store.upsert(doc, embedded, tags, db) → DB 저장 (단일 트랜잭션)
  │      └─ async with db.begin():
  │           DELETE chunks WHERE doc_id=...
  │           UPSERT Document
  │           INSERT chunks (batch)
  │           INSERT IngestionLog
  │
  ▼
[main.py] XACK (처리 완료)
```

### 에러 처리

- fetch / embed / tag 실패 → IngestionLog에 에러 기록 → **XACK 하지 않음**
- Redis Streams `pending` 상태 유지 → `XAUTOCLAIM min-idle-time=600000` 자동 재할당
- delivery-count >= 3 → **main.py에서** `XADD dlq_stream + XACK original_stream` (DLQ 이동)
  - DLQ 이동 시 원본 메시지 전체 + `failed_at` 타임스탬프를 페이로드에 포함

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

### httpx.AsyncClient 라이프사이클 (main.py)

단일 `httpx.AsyncClient`를 생성하여 모든 Fetcher에 공유 주입. 폴링 루프 종료 시 `aclose()` 호출.

```python
# main.py (핵심 구조)
async def main() -> None:
    async with httpx.AsyncClient() as http_client:
        session_factory = create_async_engine(...)  # AsyncSession factory
        redis = await aioredis.from_url(settings.redis_url)

        # Consumer Group 생성 (이미 있으면 무시)
        try:
            await redis.xgroup_create(
                STREAM_NAME, CONSUMER_GROUP, "$", mkstream=True
            )
        except ResponseError as e:
            if "BUSYGROUP" not in str(e):
                raise

        consumer_name = settings.consumer_name  # 환경변수 또는 hostname

        pipeline = Pipeline(
            chunk_fn=chunker.chunk,
            embed_fn=embedder.embed,
            tag_fn=tagger.tag,
            store_fn=store.upsert,
            session_factory=session_factory,
        )
        worker = Worker(
            redis=redis,
            pipeline=pipeline,
            http_client=http_client,
        )
        await polling_loop(redis, worker, consumer_name)
```

### Pipeline 인터페이스 (pipeline.py)

`AsyncSession` 직접 주입 대신 `async_sessionmaker`를 받아 매 `run()` 호출마다 새 세션 생성:

```python
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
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
        session_factory: async_sessionmaker[AsyncSession],  # AsyncSession 아님
    ) -> None: ...

    async def run(
        self,
        fetcher: BaseFetcher,
        event: dict,
    ) -> PipelineResult:
        async with self.session_factory() as db:  # 매 호출마다 새 세션
            # ... 파이프라인 단계 실행
            ...
```

> **변경 이유**: 폴링 루프가 Pipeline을 재사용하면서 동일 `AsyncSession`을 여러 트랜잭션에 걸쳐 사용하면 stale data, 커넥션 오염 등의 문제가 발생함. `session_factory`를 주입하여 매 처리마다 독립된 세션을 보장.

### embed/tag 병렬 실행 (pipeline.py 내부 흐름)

```python
# 단계 4+5 병렬 처리
embedded_chunks, tag_result = await asyncio.gather(
    self.embed_fn(chunks),
    self.tag_fn(doc),
)
```

> embed는 `list[ChunkData]`만, tag는 `NormalizedDocument`만 필요. 완전히 독립적이므로 병렬 처리 가능.

### store.py 트랜잭션 경계

```python
# store.py
async def upsert(
    doc: NormalizedDocument,
    chunks: list[EmbeddedChunk],
    tags: TagResult,
    db: AsyncSession,
) -> None:
    async with db.begin():  # 단일 트랜잭션 — 부분 실패 시 전체 롤백
        # 1. 기존 청크 삭제
        await db.execute(delete(Chunk).where(Chunk.doc_id == doc.doc_id))
        # 2. Document upsert
        await db.merge(Document(...))
        # 3. 새 청크 배치 삽입
        db.add_all([Chunk(...) for c in chunks])
        # 4. IngestionLog 삽입
        db.add(IngestionLog(...))
    # commit은 with 블록 종료 시 자동
```

> 트랜잭션 경계가 없으면 DELETE 성공 + INSERT 실패 시 청크 데이터 유실.

### 함수 시그니처

```python
# chunker.py
def chunk(
    doc: NormalizedDocument,
    max_tokens: int = 1000,
    overlap: float = 0.2,
) -> list[ChunkData]: ...

# embedder.py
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
Consumer 이름:   {HOSTNAME} 또는 settings.consumer_name  ← 환경변수로 외부화

DLQ Stream:      knowledge_hub_events_dlq
최대 재시도:     3회 (delivery-count >= 3 시 DLQ 이동)
```

- `XREADGROUP COUNT 10 BLOCK 5000` — 최대 10개씩, 5초 블로킹 폴링
- `XAUTOCLAIM min-idle-time=600000` — 10분 이상 pending 메시지 자동 재할당
- Debounce: `SET debounce:{doc_id} 1 EX 300 NX` — 원자적, TOCTOU 없음
- **Consumer Group 생성**: `main.py` 시작 시 `XGROUP CREATE ... MKSTREAM`, `BUSYGROUP` 오류 무시

### DLQ 이동 흐름 (main.py)

```python
# main.py — delivery-count 확인 후 DLQ 이동
pending = await redis.xpending_range(STREAM_NAME, CONSUMER_GROUP, "-", "+", 10)
for entry in pending:
    if entry["times_delivered"] >= MAX_RETRIES:
        # 원본 메시지 읽기
        msgs = await redis.xrange(STREAM_NAME, entry["message_id"], entry["message_id"])
        if msgs:
            _, data = msgs[0]
            # DLQ에 추가 (failed_at 포함)
            await redis.xadd(DLQ_STREAM, {**data, "failed_at": time.time()})
            # 원본 스트림에서 ACK 제거
            await redis.xack(STREAM_NAME, CONSUMER_GROUP, entry["message_id"])
```

---

## 7. 환경변수 (config.py)

```python
class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env")

    database_url: str
    embedding_dimension: int = 1536
    redis_url: str = "redis://localhost:6379"

    # Consumer 이름 — 수평 확장 시 인스턴스마다 유니크해야 함
    consumer_name: str = Field(default_factory=lambda: socket.gethostname())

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
| `test_pipeline.py` | content_hash skip, 신규 문서 처리, 에러 시 `status == "error"`, embed/tag 병렬 호출 확인 |
| `test_tagger.py` | Claude 응답 파싱, 잘못된 JSON → `TagResult(tags=[], category=None)` fallback |
| `test_worker.py` | `SET NX` 반환 None 시 스킵, 소스별 Fetcher 선택 |

### 통합 테스트 (`ingestion/tests/integration/`)

| 파일 | 검증 내용 |
|------|----------|
| `test_store_integration.py` | 트랜잭션 원자성: 중간 실패 시 롤백 확인, upsert 후 Chunk 수 검증 |
| `test_pipeline_integration.py` | Mock Fetcher + 실제 DB + sessionmaker로 전체 파이프라인 실행 |
| `test_debounce_integration.py` | `SET NX EX` Debounce 동작, TTL 만료 후 재처리 확인 |
| `test_dlq_integration.py` | delivery-count >= 3 시 DLQ 이동 + 원본 XACK 확인 |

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

1. `config.py`, `models.py`, `database.py` (async_sessionmaker 포함), `schemas.py` — 기반 레이어
2. `chunker.py` + 단위 테스트 — 순수 함수라 가장 먼저 완성 가능
3. `fetchers/base.py`, `fetchers/notion.py`, `fetchers/github.py` + 단위 테스트
4. `embedder.py`, `tagger.py`, `store.py` (트랜잭션 경계 포함)
5. `pipeline.py` (asyncio.gather + sessionmaker) + 단위 테스트
6. `worker.py`, `main.py` (Consumer Group 생성, DLQ 흐름, httpx lifecycle)
7. 통합 테스트 (store 트랜잭션, DLQ 이동 포함)
