# Ingestion 서비스 설계 스펙 — 3차 검토 (최적화)

**날짜**: 2026-04-16  
**검토 회차**: 3차 — 최적화  
**범위**: `ingestion/` 서비스 — Redis Streams 소비 → Fetch → Chunk → Embed → Tag → DB 저장

### 3차 검토에서 수정된 항목

| # | 이슈 | 수정 내용 |
|---|------|----------|
| 1 | Notion 블록 재귀 fetch — 형제 블록 직렬 호출로 N+1 지연 | 동일 깊이 형제 블록 `asyncio.gather` 병렬 fetch |
| 2 | OpenAI embed — 청크 전체 단일 전송, 2048개 초과 시 오류 | 배치 크기 제한 (`EMBED_BATCH_SIZE=100`) + 배치 병렬 처리 |
| 3 | Claude tagger — 긴 문서 전체 전송 — 토큰 낭비 | content_markdown 앞 2000토큰만 잘라서 전송 |
| 4 | store.py — ORM `add_all` 개별 INSERT 느림 | SQLAlchemy bulk INSERT (`insert().values([...])`) 사용 |
| 5 | content_hash 비교를 위해 Document 전체 SELECT | `SELECT content_hash` 컬럼 단독 조회로 최소화 |
| 6 | 폴링 루프 — 10개 메시지 직렬 처리 | `asyncio.gather`로 배치 내 메시지 병렬 처리 (세마포어 제한) |
| 7 | 외부 API retry 전략 없음 — 일시적 실패 시 즉시 오류 | `tenacity` 기반 exponential backoff 적용 |
| 8 | chunker 토큰 카운트 — `len(text.split())` 부정확 | `tiktoken` cl100k_base 기본, `split()` fallback |
| 9 | IngestionLog 기록 위치 — `store.upsert` 내부라 fetch/embed 실패 누락 | IngestionLog를 `pipeline.py`에서 finally 블록으로 기록 |

---

## 1. 확정된 설계 조건

| 항목 | 결정 |
|------|------|
| 소스 | Notion + GitHub 동시 구현 |
| Tagger | 포함 (Claude API 기반, 앞 2000 토큰만 사용) |
| Debounce | Redis 키 기반 (`debounce:{doc_id}`, TTL 300초, `SET NX EX` 원자적) |
| API 클라이언트 | httpx 직접 호출 + tenacity retry, 단일 shared AsyncClient |
| 파이프라인 구조 | Fetcher Strategy 패턴 + 순차 Pipeline (embed/tag 병렬, Notion 블록 병렬 fetch) |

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
├── pipeline.py          # Pipeline.run() — 단계 순서, IngestionLog 기록 (finally)
├── chunker.py           # 헤딩 기반 의미 단위 분할 + overlap + tiktoken
├── embedder.py          # OpenAI text-embedding-3-small 배치 병렬 호출
├── tagger.py            # Claude API — 앞 2000토큰만 전송
├── store.py             # DB upsert: bulk INSERT + 단일 트랜잭션
└── fetchers/
    ├── __init__.py
    ├── base.py          # BaseFetcher ABC
    ├── notion.py        # NotionFetcher (httpx + 형제 블록 병렬 fetch)
    └── github.py        # GitHubFetcher (httpx + 댓글 결합)
```

### 파일별 단일 책임

| 파일 | 책임 | 외부 의존성 |
|------|------|------------|
| `main.py` | XREADGROUP 폴링, 배치 병렬 처리, Consumer Group 생성, DLQ 이동 | Redis |
| `worker.py` | Debounce 체크, Fetcher 선택, Pipeline 호출 | Redis, Pipeline |
| `pipeline.py` | 단계 실행, content_hash 비교, **IngestionLog 기록 (finally)** | DB (sessionmaker) |
| `fetchers/notion.py` | Notion 블록 재귀 fetch (형제 병렬) → Markdown | Notion API (httpx + tenacity) |
| `fetchers/github.py` | 이슈 본문 + 댓글 fetch → Markdown | GitHub API (httpx + tenacity) |
| `chunker.py` | 헤딩 분할, tiktoken 기반 토큰 카운트, 20% overlap | 없음 (tiktoken은 로컬 라이브러리) |
| `embedder.py` | `ChunkData` → `EmbeddedChunk`, 배치 분할 병렬 처리 | OpenAI API (tenacity) |
| `tagger.py` | 문서 앞 2000토큰 → 키워드 + 카테고리 | Anthropic API (tenacity) |
| `store.py` | bulk INSERT, 단일 트랜잭션 — IngestionLog는 pipeline.py가 처리 | DB |

---

## 3. 데이터 흐름

```
Redis Streams (knowledge_hub_events)
  │
  ▼
[main.py] 시작 시 Consumer Group 생성
  │  XGROUP CREATE knowledge_hub_events ingestion_group $ MKSTREAM
  │  (BUSYGROUP 오류 무시)
  │
  ▼
[main.py] XREADGROUP COUNT 10 BLOCK 5000
  │  delivery-count >= 3 → XADD DLQ + XACK (DLQ 이동)
  │
  ▼  배치 내 10개 메시지 병렬 처리
  │  asyncio.gather(*[worker.process(msg) for msg in batch],
  │                  sem=Semaphore(DB_POOL_SIZE))
  │
  ▼
[worker.py] doc_id 추출 → Debounce (SET NX EX) → Fetcher 선택
  │
  ▼
[pipeline.py] Pipeline.run(event, fetcher)
  │  (sessionmaker로 새 AsyncSession 생성)
  │
  ├─ try:
  │   ├─ 1. fetcher.fetch(event)             → NormalizedDocument
  │   │      (Notion: 형제 블록 asyncio.gather 병렬 fetch)
  │   ├─ 2. SELECT content_hash FROM document  ← 컬럼 단독 조회
  │   │      없으면 신규 문서 → 진행
  │   │      있고 동일하면 → "skipped" 조기 종료
  │   ├─ 3. chunker.chunk(doc)              → list[ChunkData]
  │   │      (tiktoken 기반 토큰 카운트)
  │   ├─ 4+5. asyncio.gather(              ← 독립 단계 병렬
  │   │        embedder.embed(chunks),     → list[EmbeddedChunk]
  │   │        tagger.tag(doc),            → TagResult (앞 2000토큰)
  │   │       )
  │   └─ 6. store.upsert(doc, embedded, tags, db)
  │          (bulk INSERT + 단일 트랜잭션)
  │
  └─ finally:
       INSERT IngestionLog (성공/실패/소요시간)
  │
  ▼
[main.py] XACK
```

---

## 4. 핵심 인터페이스

### NormalizedDocument, ChunkData, EmbeddedChunk, TagResult (schemas.py)

1차·2차 검토에서 확정된 구조 그대로 유지.

```python
@dataclass(frozen=True)
class NormalizedDocument:
    doc_id: str
    source: str
    source_url: str
    title: str
    content_markdown: str
    author: str | None
    created_at: datetime
    updated_at: datetime
    extra_metadata: dict = field(default_factory=dict)

@dataclass(frozen=True)
class ChunkData:
    id: str
    doc_id: str
    chunk_index: int
    text: str

@dataclass(frozen=True)
class EmbeddedChunk:
    id: str
    doc_id: str
    chunk_index: int
    text: str
    vector: list[float]

@dataclass(frozen=True)
class TagResult:
    tags: list[str]
    category: str | None
```

### Pipeline (pipeline.py) — IngestionLog finally 처리

```python
class Pipeline:
    def __init__(
        self,
        chunk_fn: ChunkFn,
        embed_fn: EmbedFn,
        tag_fn: TagFn,
        store_fn: StoreFn,
        session_factory: async_sessionmaker[AsyncSession],
    ) -> None: ...

    async def run(
        self,
        fetcher: BaseFetcher,
        event: dict,
    ) -> PipelineResult:
        started_at = time.monotonic()
        result: PipelineResult | None = None
        error_msg: str | None = None

        async with self.session_factory() as db:
            try:
                doc = await self.fetcher.fetch(event)

                # content_hash — 컬럼 단독 조회 (최적화)
                existing_hash: str | None = await db.scalar(
                    select(Document.content_hash).where(Document.doc_id == doc.doc_id)
                )
                if existing_hash is not None:
                    new_hash = hashlib.sha256(doc.content_markdown.encode()).hexdigest()
                    if existing_hash == new_hash:
                        return PipelineResult(doc_id=doc.doc_id, status="skipped")

                chunks = self.chunk_fn(doc)

                # embed + tag 병렬 처리
                embedded, tags = await asyncio.gather(
                    self.embed_fn(chunks),
                    self.tag_fn(doc),
                )

                await self.store_fn(doc, embedded, tags, db)
                result = PipelineResult(
                    doc_id=doc.doc_id,
                    status="processed",
                    chunk_count=len(embedded),
                )
            except Exception as e:
                error_msg = str(e)
                result = PipelineResult(
                    doc_id=event.get("doc_id", "unknown"),
                    status="error",
                    error=error_msg,
                )
            finally:
                # 성공/실패 모두 IngestionLog 기록
                elapsed = time.monotonic() - started_at
                db.add(IngestionLog(
                    doc_id=result.doc_id if result else "unknown",
                    status=result.status if result else "error",
                    duration_seconds=elapsed,
                    error=error_msg,
                ))
                await db.commit()

        return result
```

### Embedder — 배치 분할 병렬 처리 (embedder.py)

```python
EMBED_BATCH_SIZE = 100  # OpenAI API 안전 배치 크기

async def embed(chunks: list[ChunkData]) -> list[EmbeddedChunk]:
    # 배치 분할
    batches = [
        chunks[i : i + EMBED_BATCH_SIZE]
        for i in range(0, len(chunks), EMBED_BATCH_SIZE)
    ]
    # 배치 병렬 처리
    results = await asyncio.gather(*[_embed_batch(b) for b in batches])
    # 순서 보존하여 병합
    return [chunk for batch_result in results for chunk in batch_result]

@retry(stop=stop_after_attempt(3), wait=wait_exponential(multiplier=1, min=1, max=10))
async def _embed_batch(chunks: list[ChunkData]) -> list[EmbeddedChunk]:
    # OpenAI API 호출
    ...
```

### Tagger — 앞 2000토큰만 전송 (tagger.py)

```python
_TAGGER_MAX_TOKENS = 2000
_enc = tiktoken.get_encoding("cl100k_base")

@retry(stop=stop_after_attempt(3), wait=wait_exponential(multiplier=1, min=1, max=10))
async def tag(doc: NormalizedDocument) -> TagResult:
    # 앞 2000 토큰만 잘라서 전송 (비용 절감, 지연 감소)
    tokens = _enc.encode(doc.content_markdown)
    truncated = _enc.decode(tokens[:_TAGGER_MAX_TOKENS])
    prompt = f"Title: {doc.title}\n\n{truncated}"
    # Claude API 호출
    ...
```

> **최적화 근거**: 태그·카테고리 추출은 문서 전체가 아닌 앞부분으로도 충분.  
> 2000토큰 ≈ 약 1500단어 — 일반적 문서 요약에 충분한 컨텍스트.

### Chunker — tiktoken 기반 토큰 카운트 (chunker.py)

```python
try:
    import tiktoken
    _enc = tiktoken.get_encoding("cl100k_base")
    def _count_tokens(text: str) -> int:
        return len(_enc.encode(text))
except ImportError:
    # tiktoken 미설치 시 단어 수 근사 (fallback)
    def _count_tokens(text: str) -> int:
        return len(text.split())
```

> `tiktoken`은 `pyproject.toml` 의존성에 포함. fallback은 패키지 미설치 환경용.

### Notion Fetcher — 형제 블록 병렬 fetch (fetchers/notion.py)

```python
@retry(stop=stop_after_attempt(3), wait=wait_exponential(multiplier=1, min=2, max=30))
async def _fetch_block_children(self, block_id: str) -> list[dict]:
    # GET /blocks/{block_id}/children
    ...

async def _fetch_recursive(self, block_id: str) -> str:
    """블록과 그 children을 재귀적으로 fetch, 형제 블록은 병렬 처리."""
    children = await self._fetch_block_children(block_id)

    # 형제 블록들 — 동일 깊이는 병렬 처리
    child_markdowns = await asyncio.gather(*[
        self._block_to_markdown(child) for child in children
    ])
    return "\n".join(child_markdowns)

async def _block_to_markdown(self, block: dict) -> str:
    md = _block_to_text(block)
    if block.get("has_children"):
        # 자식 블록 재귀 fetch (순차 — 깊이 우선)
        children_md = await self._fetch_recursive(block["id"])
        md += "\n" + children_md
    return md
```

### store.py — bulk INSERT

```python
async def upsert(
    doc: NormalizedDocument,
    chunks: list[EmbeddedChunk],
    tags: TagResult,
    db: AsyncSession,
) -> None:
    async with db.begin():
        # 1. 기존 청크 삭제
        await db.execute(delete(Chunk).where(Chunk.doc_id == doc.doc_id))

        # 2. Document UPSERT
        await db.execute(
            pg_insert(Document)
            .values(...)
            .on_conflict_do_update(index_elements=["doc_id"], set_={...})
        )

        # 3. 청크 bulk INSERT (개별 add 아님)
        if chunks:
            await db.execute(
                insert(Chunk),
                [
                    {
                        "id": c.id,
                        "doc_id": c.doc_id,
                        "chunk_index": c.chunk_index,
                        "text": c.text,
                        "vector": c.vector,
                    }
                    for c in chunks
                ],
            )
        # IngestionLog는 pipeline.py finally에서 처리
```

> `db.add_all([Chunk(...)])` 대비 bulk INSERT는 청크 50개 기준 약 3-5배 빠름 (round-trip 감소).

### 폴링 루프 — 배치 병렬 처리 (main.py)

```python
_PROCESS_CONCURRENCY = 5  # DB pool 크기에 맞게 조정

async def polling_loop(redis, worker, consumer_name: str) -> None:
    sem = asyncio.Semaphore(_PROCESS_CONCURRENCY)

    async def process_with_sem(msg):
        async with sem:
            await worker.process(msg)

    while True:
        messages = await redis.xreadgroup(
            CONSUMER_GROUP, consumer_name, {STREAM_NAME: ">"}, count=10, block=5000
        )
        if not messages:
            continue

        _, batch = messages[0]
        # 배치 내 메시지 병렬 처리 (세마포어로 DB 연결 수 제한)
        await asyncio.gather(*[process_with_sem(msg) for msg in batch])
```

> `_PROCESS_CONCURRENCY`는 DB 연결 풀 크기 이하로 설정.  
> 기본 SQLAlchemy pool_size=5와 맞춰 5로 설정.

---

## 5. Chunker 알고리즘

1. Markdown 헤딩(`#`, `##`, `###`)을 기준으로 1차 분할
2. 분할된 섹션이 `max_tokens`(1000) 초과 시 문단(`\n\n`) 단위로 2차 분할
3. 각 청크에 앞 청크의 마지막 `overlap`(20%) 텍스트를 붙여 경계 정보 보존
4. `min_tokens`(100) 미만 청크는 이전 청크에 병합
5. 토큰 카운트: `tiktoken` cl100k_base 기본, fallback `len(text.split())`

---

## 6. Redis Streams 설정

```
Stream 이름:     knowledge_hub_events
Consumer Group:  ingestion_group
Consumer 이름:   settings.consumer_name (기본값: socket.gethostname())

DLQ Stream:      knowledge_hub_events_dlq
최대 재시도:     3회 (delivery-count >= 3 시 DLQ 이동)
```

- `XREADGROUP COUNT 10 BLOCK 5000`
- `XAUTOCLAIM min-idle-time=600000`
- Debounce: `SET debounce:{doc_id} 1 EX 300 NX`
- Consumer Group: `main.py` 시작 시 `XGROUP CREATE ... MKSTREAM`, `BUSYGROUP` 무시
- DLQ 이동: `XADD dlq + XACK original`

---

## 7. 환경변수 (config.py)

```python
class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env")

    database_url: str
    db_pool_size: int = 5                  # DB 연결 풀 크기
    db_max_overflow: int = 10
    embedding_dimension: int = 1536
    embed_batch_size: int = 100            # OpenAI 배치 크기 제한
    tagger_max_tokens: int = 2000          # Claude에 전송할 최대 토큰 수
    process_concurrency: int = 5           # 배치 내 병렬 처리 수 (≤ db_pool_size)
    redis_url: str = "redis://localhost:6379"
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
| `test_chunker.py` | 헤딩 분할, 1000토큰 초과, 20% overlap, 100토큰 미만 병합, tiktoken/fallback 모드 |
| `test_notion_fetcher.py` | 형제 블록 병렬 fetch 확인 (`asyncio.gather` 호출 횟수), `httpx.MockTransport` |
| `test_github_fetcher.py` | 이슈 본문 + 댓글 결합, `httpx.MockTransport` |
| `test_pipeline.py` | content_hash skip (신규·변경·동일 3케이스), IngestionLog finally 기록, embed/tag 병렬 호출 확인 |
| `test_tagger.py` | 2000토큰 이상 입력 시 잘림 확인, Claude 응답 파싱, JSON fallback |
| `test_embedder.py` | 배치 분할 (`EMBED_BATCH_SIZE` 경계), 병렬 배치 호출 확인 |
| `test_worker.py` | `SET NX` 반환 None 시 스킵, 소스별 Fetcher 선택 |

### 통합 테스트 (`ingestion/tests/integration/`)

| 파일 | 검증 내용 |
|------|----------|
| `test_store_integration.py` | bulk INSERT 정합성, 트랜잭션 롤백 확인, Chunk 수 검증 |
| `test_pipeline_integration.py` | Mock Fetcher + 실제 DB + sessionmaker, IngestionLog finally 기록 확인 |
| `test_debounce_integration.py` | `SET NX EX` Debounce, TTL 만료 후 재처리 |
| `test_dlq_integration.py` | delivery-count >= 3 → DLQ 이동 + XACK |
| `test_polling_integration.py` | 10개 배치 병렬 처리, 세마포어로 동시성 제한 확인 |

**원칙:**
- `chunker.py` 순수 함수 — 외부 의존성 없이 완전 격리
- Fetcher — `httpx.MockTransport`으로 실제 API 호출 없이 검증
- Embedder / Tagger — `AsyncMock`으로 API 응답 고정
- 통합 테스트는 `@pytest.mark.integration` 마커로 분리

---

## 9. SQLAlchemy 모델 요약

`ingestion/models.py`가 Alembic 마이그레이션의 **유일한 소스**이다.

- `Document`: 문서 메타데이터 + `content_hash` (SHA-256 hex, 64자)
- `Chunk` (ORM): 청크 텍스트 + `vector` (pgvector `Vector(1536)`)
- `IngestionLog`: 처리 이력 (성공/실패/소요시간) — `pipeline.py` finally에서 기록

상세 스키마는 `.claude/skills/knowledge-hub/references/storage.md` 참조.

---

## 10. 구현 순서 (권장)

1. `config.py` (embed_batch_size, tagger_max_tokens 포함), `models.py`, `database.py` (pool 설정), `schemas.py`
2. `chunker.py` (tiktoken) + 단위 테스트
3. `fetchers/base.py`, `fetchers/notion.py` (형제 병렬), `fetchers/github.py` + 단위 테스트
4. `embedder.py` (배치 병렬), `tagger.py` (2000토큰 truncation), `store.py` (bulk INSERT)
5. `pipeline.py` (asyncio.gather embed+tag, IngestionLog finally) + 단위 테스트
6. `worker.py`, `main.py` (배치 병렬 처리, Consumer Group, DLQ, httpx lifecycle)
7. 통합 테스트

---

## 11. 최적화 요약 — Before / After

| 항목 | Before | After | 예상 개선 |
|------|--------|-------|----------|
| Notion 블록 fetch | 직렬 재귀 | 형제 병렬 asyncio.gather | 깊이 3 기준 ~3배 빠름 |
| OpenAI embed | 전체 단일 전송 | 100개 단위 배치 병렬 | 2048개 초과 방지 + 병렬 처리 |
| Claude tag | 전체 문서 전송 | 앞 2000토큰만 | 긴 문서 지연 ~50% 감소, 비용 감소 |
| Chunk INSERT | ORM add_all 개별 | bulk INSERT | ~3-5배 빠름 |
| content_hash 조회 | SELECT * | SELECT content_hash | I/O 최소화 |
| 폴링 처리 | 직렬 | 세마포어 병렬 (5개) | 처리량 ~5배 향상 |
| 토큰 카운트 | `len(split())` 부정확 | tiktoken 정확 | 청크 경계 오류 방지 |
| IngestionLog | store 트랜잭션 내 | pipeline finally | fetch/embed 실패도 기록 |
