# Ingestion Service Performance Optimization Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** ingestion/ 서비스의 처리량을 10 docs/min → 50 docs/min (5배)으로, P95 레이턴시를 30s → 5s (6배)로 개선한다.

**Architecture:** 인메모리 해시 캐시로 DB round-trip 감소 → Chunk 모델에 content_hash 컬럼 추가(마이그레이션) → 청크 diff로 불필요한 DELETE 제거 → DB 커넥션 풀 최적화 → 복합 인덱스 추가 → 배치 로그 라이터 순으로 진행한다. 각 태스크는 독립적이고 측정 가능한 성능 개선을 제공한다.

**Tech Stack:** Python 3.13+, SQLAlchemy 2.0 async, asyncpg, asyncio, Alembic

---

> **실행 순서:** 보안 플랜(`2026-04-21-security-fixes.md`) **완료 후** 이 플랜을 실행한다.
> 품질 플랜(`2026-04-21-code-quality-improvements.md`)은 이 플랜 완료 후 실행한다.

---

## File Map

| 파일 | 작업 |
|------|------|
| `ingestion/pipeline.py` | 수정: 인메모리 해시 캐시 추가 (PERF-01) |
| `ingestion/models.py` | 수정: Chunk에 content_hash 컬럼 추가, 복합 인덱스 추가 (PERF-02, PERF-04) |
| `alembic/versions/` | 신규: content_hash 컬럼 + 복합 인덱스 마이그레이션 |
| `ingestion/store.py` | 수정: 청크 diff 로직, store.upsert() 필드명 수정 (PERF-02, PERF-05) |
| `ingestion/database.py` | 수정: pool 최적화, pool_recycle, 타임아웃 (PERF-03, PERF-08) |
| `ingestion/config.py` | 수정: 환경별 풀 크기 설정 추가 |
| `ingestion/utils/batch_log_writer.py` | 신규 생성: 배치 로그 라이터 (PERF-07) |
| `ingestion/tests/unit/test_pipeline_cache.py` | 신규 생성: 해시 캐시 테스트 |
| `ingestion/tests/unit/test_store_bulk.py` | 신규 생성: Bulk INSERT, diff 테스트 |
| `ingestion/tests/unit/test_batch_log_writer.py` | 신규 생성: 배치 로그 라이터 테스트 |

---

## Task 1: 인메모리 해시 캐시로 DB round-trip 제거 (PERF-01, PERF-06)

**Files:**
- Modify: `ingestion/pipeline.py`
- Create: `ingestion/tests/unit/test_pipeline_cache.py`

현재 `ingestion/pipeline.py`의 `run()` 메서드:
```python
# pipeline.py:72-74 (현재 코드)
existing_hash: str | None = await db.scalar(
    select(Document.content_hash).where(Document.doc_id == doc.doc_id)
)
```
매 문서마다 DB round-trip이 발생한다. 인메모리 TTL 캐시로 동일 doc_id의 반복 쿼리를 제거한다.

- [ ] **Step 1: 테스트 작성 (RED)**

```python
# ingestion/tests/unit/test_pipeline_cache.py
import pytest
from unittest.mock import AsyncMock


@pytest.mark.asyncio
async def test_hash_cache_hit_skips_db_query():
    """캐시 히트 시 DB 쿼리 없이 hash 반환."""
    from pipeline import HashCache
    cache = HashCache(max_size=100, ttl=300)

    result = await cache.get("doc-123")
    assert result is None

    await cache.set("doc-123", "abc123hash")

    result = await cache.get("doc-123")
    assert result == "abc123hash"


@pytest.mark.asyncio
async def test_hash_cache_evicts_on_max_size():
    """max_size 초과 시 오래된 항목 제거."""
    from pipeline import HashCache
    cache = HashCache(max_size=3, ttl=300)

    await cache.set("doc-1", "hash1")
    await cache.set("doc-2", "hash2")
    await cache.set("doc-3", "hash3")
    await cache.set("doc-4", "hash4")

    total = sum(
        1 for k in ["doc-1", "doc-2", "doc-3", "doc-4"]
        if await cache.get(k) is not None
    )
    assert total <= 3


@pytest.mark.asyncio
async def test_hash_cache_miss_returns_none():
    """캐시에 없는 doc_id는 None 반환."""
    from pipeline import HashCache
    cache = HashCache(max_size=10, ttl=300)
    result = await cache.get("nonexistent-doc")
    assert result is None
```

- [ ] **Step 2: 테스트 실행 (FAIL)**

```bash
cd ingestion && python -m pytest tests/unit/test_pipeline_cache.py -v
```
Expected: FAIL — `HashCache` 클래스 없음

- [ ] **Step 3: pipeline.py에 HashCache 추가**

`ingestion/pipeline.py`에서 `from fetchers.base import BaseFetcher` 아래에 삽입:

```python
# ingestion/pipeline.py — Pipeline 클래스 정의 위에 추가
import asyncio


class HashCache:
    """doc_id → content_hash 인메모리 캐시.

    단일 asyncio worker 환경에서 DB round-trip을 줄인다.
    """

    def __init__(self, max_size: int = 10_000, ttl: int = 300) -> None:
        self._store: dict[str, str | None] = {}
        self._max_size = max_size
        self._lock = asyncio.Lock()

    async def get(self, doc_id: str) -> str | None:
        """캐시에서 hash 조회. 없으면 None."""
        async with self._lock:
            return self._store.get(doc_id, None)

    async def set(self, doc_id: str, content_hash: str | None) -> None:
        """캐시에 hash 저장. max_size 초과 시 가장 오래된 항목 20% 제거."""
        async with self._lock:
            if len(self._store) >= self._max_size:
                evict = self._max_size // 5
                for _ in range(evict):
                    try:
                        self._store.pop(next(iter(self._store)))
                    except StopIteration:
                        break
            self._store[doc_id] = content_hash

    async def invalidate(self, doc_id: str) -> None:
        """doc_id 캐시 무효화."""
        async with self._lock:
            self._store.pop(doc_id, None)
```

`Pipeline.__init__`에 캐시 추가:

```python
# ingestion/pipeline.py — Pipeline.__init__ 내부
# 현재 코드
class Pipeline:
    def __init__(
        self,
        chunk_fn: ChunkFn,
        embed_fn: EmbedFn,
        tag_fn: TagFn,
        store_fn: StoreFn,
        session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        self._chunk_fn = chunk_fn
        self._embed_fn = embed_fn
        self._tag_fn = tag_fn
        self._store_fn = store_fn
        self._session_factory = session_factory

# 수정 후 (마지막 줄에 추가)
        self._hash_cache = HashCache(max_size=10_000, ttl=300)
```

`Pipeline.run()`에서 DB 쿼리 앞에 캐시 조회 추가:

```python
# 현재 코드 (pipeline.py:72-74)
existing_hash: str | None = await db.scalar(
    select(Document.content_hash).where(Document.doc_id == doc.doc_id)
)

# 수정 후 — doc_id 확보 직후 (pipeline.py:69 이후)
existing_hash = await self._hash_cache.get(doc.doc_id)
if existing_hash is None:
    existing_hash = await db.scalar(
        select(Document.content_hash).where(Document.doc_id == doc.doc_id)
    )
    await self._hash_cache.set(doc.doc_id, existing_hash)
```

저장 완료 후 (`self._store_fn(doc, ...)` 호출 뒤) 캐시 갱신 추가:

```python
await self._store_fn(doc, embed_result, tags, db)
new_hash = hashlib.sha256(doc.content_markdown.encode()).hexdigest()
await self._hash_cache.set(doc.doc_id, new_hash)
```

- [ ] **Step 4: 테스트 실행 (PASS)**

```bash
cd ingestion && python -m pytest tests/unit/test_pipeline_cache.py -v
```
Expected: 3 tests PASS

- [ ] **Step 5: 기존 pipeline 테스트 확인**

```bash
cd ingestion && python -m pytest tests/unit/test_pipeline.py -v
```
Expected: 모든 기존 테스트 PASS

- [ ] **Step 6: 커밋**

```bash
git add ingestion/pipeline.py ingestion/tests/unit/test_pipeline_cache.py
git commit -m "perf: add in-memory HashCache to reduce DB round-trips (PERF-01, PERF-06)"
```

---

## Task 2: Chunk 모델에 content_hash 컬럼 추가 (마이그레이션 선행 필요)

**Files:**
- Modify: `ingestion/models.py` — `Chunk` 클래스에 `content_hash` 컬럼 추가
- Create: `alembic/versions/XXXX_add_chunk_content_hash.py`

> **이 Task는 Task 3 (청크 diff 로직) 실행 전에 반드시 완료해야 한다.**
> Task 3의 `_compute_chunk_diff`는 `Chunk.content_hash`를 SELECT 하는데,
> 현재 `Chunk` ORM 모델에는 이 컬럼이 없다.

현재 `ingestion/models.py`의 `Chunk` 클래스:
```python
class Chunk(Base):
    __tablename__ = "chunks"
    id = Column(String, primary_key=True)
    doc_id = Column(String, ForeignKey("documents.doc_id", ondelete="CASCADE"))
    chunk_index = Column(Integer, nullable=False)
    text = Column(Text, nullable=False)
    heading_context = Column(String, nullable=True)
    embedding = Column(Vector(EMBEDDING_DIMENSION), nullable=False)
    token_count = Column(Integer, nullable=True)
    # content_hash 없음 — Task 2에서 추가
```

- [ ] **Step 1: 테스트 작성 (RED)**

```python
# ingestion/tests/unit/test_models_chunk_hash.py
def test_chunk_has_content_hash_column():
    """Chunk 모델에 content_hash 컬럼이 존재한다."""
    from models import Chunk
    assert hasattr(Chunk, "content_hash")
    col = Chunk.__table__.c.get("content_hash")
    assert col is not None
```

- [ ] **Step 2: 테스트 실행 (FAIL)**

```bash
cd ingestion && python -m pytest tests/unit/test_models_chunk_hash.py -v
```
Expected: FAIL — `content_hash` 컬럼 없음

- [ ] **Step 3: models.py에 content_hash 컬럼 추가**

`ingestion/models.py`의 `Chunk` 클래스에 `token_count` 아래에 추가:

```python
# 현재 Chunk 클래스 (models.py)
class Chunk(Base):
    __tablename__ = "chunks"
    id = Column(String, primary_key=True)
    doc_id = Column(String, ForeignKey("documents.doc_id", ondelete="CASCADE"))
    chunk_index = Column(Integer, nullable=False)
    text = Column(Text, nullable=False)
    heading_context = Column(String, nullable=True)
    embedding = Column(Vector(EMBEDDING_DIMENSION), nullable=False)
    token_count = Column(Integer, nullable=True)

# 수정 후 — token_count 아래에 한 줄 추가
    content_hash = Column(String(64), nullable=True)   # sha256 hex of text
```

- [ ] **Step 4: 테스트 실행 (PASS)**

```bash
cd ingestion && python -m pytest tests/unit/test_models_chunk_hash.py -v
```
Expected: PASS (ORM 모델 레벨)

- [ ] **Step 5: Alembic 마이그레이션 생성**

```bash
cd /Users/gong-gyuheon/git/knowledge-hub
docker compose up -d postgres
alembic revision --autogenerate -m "add_chunk_content_hash"
```

- [ ] **Step 6: 생성된 마이그레이션 파일 확인 및 수동 보완**

생성된 파일에서 `content_hash` 컬럼 추가 여부 확인. autogenerate가 Vector 타입 때문에 컬럼을 못 잡으면 수동 추가:

```python
# alembic/versions/XXXX_add_chunk_content_hash.py
def upgrade() -> None:
    op.add_column(
        "chunks",
        sa.Column("content_hash", sa.String(64), nullable=True),
    )


def downgrade() -> None:
    op.drop_column("chunks", "content_hash")
```

- [ ] **Step 7: 마이그레이션 적용**

```bash
alembic upgrade head
```
Expected: 마이그레이션 성공

- [ ] **Step 8: 컬럼 확인**

```bash
docker compose exec postgres psql -U khub -d knowledge_hub -c "\d chunks"
```
Expected: `content_hash | character varying(64)` 컬럼 표시

- [ ] **Step 9: 커밋**

```bash
git add ingestion/models.py alembic/versions/
git commit -m "perf: add content_hash column to Chunk model for diff optimization (PERF-02 prereq)"
```

---

## Task 3: 청크 Diff 로직 + Bulk INSERT 명시화 (PERF-02, PERF-05)

**Files:**
- Modify: `ingestion/store.py`
- Create: `ingestion/tests/unit/test_store_bulk.py`

> **선행 조건:** Task 2 완료 필요 (Chunk.content_hash 컬럼이 DB에 존재해야 함)

현재 `ingestion/store.py`의 `upsert()` 함수: 매번 모든 청크를 DELETE 후 INSERT한다. 변경된 청크만 처리하는 diff 로직으로 교체한다.

현재 `ingestion/schemas.py`의 `EmbeddedChunk`:
```python
@dataclass(frozen=True)
class EmbeddedChunk:
    id: str
    doc_id: str
    chunk_index: int
    text: str
    vector: list[float]
    content_hash: str    # sha256 hex of text — 이미 존재함
    token_count: int | None = None
    heading_context: str | None = None
```
`EmbeddedChunk`에 `content_hash` 필드가 이미 있다. Task 2에서 DB 모델에도 추가했으므로 이제 diff 로직에서 사용할 수 있다.

- [ ] **Step 1: 테스트 작성 (RED)**

```python
# ingestion/tests/unit/test_store_bulk.py
import pytest
from unittest.mock import MagicMock


@pytest.mark.asyncio
async def test_compute_chunk_diff_all_unchanged():
    """청크 내용이 동일하면 to_insert, to_update, to_delete 모두 빈 목록."""
    from store import _compute_chunk_diff

    existing = {"id-1": "hash-aaa", "id-2": "hash-bbb"}
    new_chunks = [
        MagicMock(id="id-1", content_hash="hash-aaa"),
        MagicMock(id="id-2", content_hash="hash-bbb"),
    ]

    to_insert, to_update, to_delete = _compute_chunk_diff(existing, new_chunks)

    assert len(to_insert) == 0
    assert len(to_update) == 0
    assert len(to_delete) == 0


@pytest.mark.asyncio
async def test_compute_chunk_diff_detects_new_chunk():
    """새 청크는 to_insert에 포함."""
    from store import _compute_chunk_diff

    existing = {"id-1": "hash-aaa"}
    new_chunks = [
        MagicMock(id="id-1", content_hash="hash-aaa"),
        MagicMock(id="id-2", content_hash="hash-new"),
    ]

    to_insert, to_update, to_delete = _compute_chunk_diff(existing, new_chunks)

    assert len(to_insert) == 1
    assert to_insert[0].id == "id-2"


@pytest.mark.asyncio
async def test_compute_chunk_diff_detects_deleted_chunk():
    """없어진 청크는 to_delete에 포함."""
    from store import _compute_chunk_diff

    existing = {"id-1": "hash-aaa", "id-old": "hash-old"}
    new_chunks = [
        MagicMock(id="id-1", content_hash="hash-aaa"),
    ]

    to_insert, to_update, to_delete = _compute_chunk_diff(existing, new_chunks)

    assert "id-old" in to_delete


@pytest.mark.asyncio
async def test_compute_chunk_diff_detects_updated_chunk():
    """내용이 변경된 청크는 to_update에 포함."""
    from store import _compute_chunk_diff

    existing = {"id-1": "hash-old"}
    new_chunks = [
        MagicMock(id="id-1", content_hash="hash-new"),
    ]

    to_insert, to_update, to_delete = _compute_chunk_diff(existing, new_chunks)

    assert len(to_update) == 1
    assert to_update[0].id == "id-1"
```

- [ ] **Step 2: 테스트 실행 (FAIL)**

```bash
cd ingestion && python -m pytest tests/unit/test_store_bulk.py -v
```
Expected: FAIL — `_compute_chunk_diff` 없음

- [ ] **Step 3: store.py에 _compute_chunk_diff 추가**

`ingestion/store.py` 상단 (import 아래, 함수 정의 위)에 추가:

```python
# ingestion/store.py — 기존 import 이후에 추가
from typing import Any


def _compute_chunk_diff(
    existing: dict[str, str],   # {chunk_id: content_hash}
    new_chunks: list[Any],      # EmbeddedChunk 목록
) -> tuple[list, list, list]:
    """기존 청크와 새 청크를 비교하여 변경 사항 계산.

    Returns:
        (to_insert, to_update, to_delete) 튜플.
        to_delete는 chunk_id 문자열 목록.
    """
    new_by_id = {c.id: c for c in new_chunks}

    to_insert = [c for c in new_chunks if c.id not in existing]
    to_update = [
        c for c in new_chunks
        if c.id in existing and existing[c.id] != c.content_hash
    ]
    to_delete = [
        chunk_id for chunk_id in existing
        if chunk_id not in new_by_id
    ]

    return to_insert, to_update, to_delete
```

- [ ] **Step 4: store.upsert() diff 로직으로 교체**

`ingestion/store.py`의 `upsert()` 함수를 아래로 교체한다.

> **필드명 주의:** `NormalizedDocument`의 URL 필드는 `source_url`, 메타데이터 필드는 `extra_metadata`다 (`url`이나 `metadata`가 아님).

```python
# ingestion/store.py — upsert() 전체 교체
async def upsert(
    doc: NormalizedDocument,
    chunks: list[EmbeddedChunk],
    tags: TagResult,
    db: AsyncSession,
) -> None:
    content_hash = hashlib.sha256(doc.content_markdown.encode()).hexdigest()
    now = datetime.now(timezone.utc).replace(tzinfo=None)

    # 1. 기존 청크 조회 (id + content_hash만)
    existing_rows = await db.execute(
        select(Chunk.id, Chunk.content_hash).where(Chunk.doc_id == doc.doc_id)
    )
    existing = {row.id: (row.content_hash or "") for row in existing_rows}

    # 2. Document UPSERT
    await db.execute(
        insert(Document)
        .values(
            doc_id=doc.doc_id,
            source=doc.source,
            title=doc.title,
            source_url=doc.source_url,      # NormalizedDocument.source_url
            content_hash=content_hash,
            content_markdown=doc.content_markdown,
            metadata_=doc.extra_metadata,   # NormalizedDocument.extra_metadata
            tags=tags.tags,
            category=tags.category,
            updated_at=now,
        )
        .on_conflict_do_update(
            index_elements=["doc_id"],
            set_={
                "content_hash": content_hash,
                "content_markdown": doc.content_markdown,
                "metadata_": doc.extra_metadata,
                "tags": tags.tags,
                "category": tags.category,
                "updated_at": now,
            },
        )
    )

    # 3. Chunk diff 계산
    to_insert, to_update, to_delete = _compute_chunk_diff(existing, chunks)

    # 4. 변경된 청크만 처리
    if to_delete:
        await db.execute(delete(Chunk).where(Chunk.id.in_(to_delete)))

    if to_insert:
        await db.execute(
            insert(Chunk).values([
                {
                    "id": c.id,
                    "doc_id": c.doc_id,
                    "chunk_index": c.chunk_index,
                    "text": c.text,
                    "heading_context": c.heading_context,
                    "embedding": c.vector,
                    "token_count": c.token_count,
                    "content_hash": c.content_hash,
                }
                for c in to_insert
            ])
        )

    if to_update:
        for chunk in to_update:
            await db.execute(
                update(Chunk)
                .where(Chunk.id == chunk.id)
                .values(
                    text=chunk.text,
                    heading_context=chunk.heading_context,
                    embedding=chunk.vector,
                    token_count=chunk.token_count,
                    content_hash=chunk.content_hash,
                )
            )

    logger.debug(
        "Chunk diff: doc_id=%s insert=%d update=%d delete=%d",
        doc.doc_id, len(to_insert), len(to_update), len(to_delete),
    )
```

- [ ] **Step 5: 테스트 실행 (PASS)**

```bash
cd ingestion && python -m pytest tests/unit/test_store_bulk.py -v
```
Expected: 4 tests PASS

- [ ] **Step 6: 기존 store 테스트 확인**

```bash
cd ingestion && python -m pytest tests/unit/test_store.py -v
```
Expected: 모든 기존 테스트 PASS

- [ ] **Step 7: 커밋**

```bash
git add ingestion/store.py ingestion/tests/unit/test_store_bulk.py
git commit -m "perf: chunk diff to avoid full DELETE+INSERT, explicit bulk INSERT (PERF-02, PERF-05)"
```

---

## Task 4: DB 커넥션 풀 최적화 (PERF-03, PERF-08)

**Files:**
- Modify: `ingestion/database.py`
- Modify: `ingestion/config.py`

> **참고:** 보안 플랜 Task 5에서 `database.py`에 `pool_pre_ping=True`와 `pool_recycle`을 추가했다면 이 Task에서는 `pool_timeout` 설정과 환경변수 지원만 추가한다. 보안 플랜 Task 5를 먼저 완료했는지 확인한다.

현재 `ingestion/database.py`:
```python
# 보안 플랜 적용 후 상태 (pool_pre_ping, pool_recycle 이미 있음)
engine = create_async_engine(
    settings.database_url,
    echo=False,
    pool_size=settings.db_pool_size,
    max_overflow=settings.db_max_overflow,
    pool_pre_ping=True,
    pool_recycle=3600,
    pool_timeout=30,
    connect_args={...},
)
```

현재 `ingestion/config.py`의 `db_pool_size` 필드:
```python
db_pool_size: int = Field(default=5, ge=1, le=50)
```
`DB_POOL_SIZE` 환경변수로 제어하려면 `alias` 설정이 필요하다.

- [ ] **Step 1: 테스트 작성 (RED)**

```python
# ingestion/tests/unit/test_db_pool.py
import pytest
from unittest.mock import patch
import os


def test_engine_pool_pre_ping_enabled():
    """pool_pre_ping=True 설정 확인."""
    import importlib
    import database
    importlib.reload(database)
    assert database.engine.pool._pre_ping is True


def test_engine_pool_recycle_set():
    """pool_recycle이 양수 값으로 설정 확인."""
    import importlib
    import database
    importlib.reload(database)
    assert database.engine.pool._recycle > 0


def test_config_db_pool_size_from_env():
    """DB_POOL_SIZE 환경변수가 config.db_pool_size에 반영."""
    with patch.dict(os.environ, {
        "DB_POOL_SIZE": "20",
        "DATABASE_URL": "postgresql+asyncpg://app:pass@db/hub",
        "NOTION_API_KEY": "secret_" + "a" * 40,
        "GITHUB_TOKEN": "ghp_" + "a" * 36,
        "OPENAI_API_KEY": "sk-" + "a" * 48,
        "ANTHROPIC_API_KEY": "sk-ant-" + "a" * 96,
    }):
        import importlib
        import config
        importlib.reload(config)
        s = config.Settings()
        assert s.db_pool_size == 20
```

- [ ] **Step 2: 테스트 실행 (FAIL)**

```bash
cd ingestion && python -m pytest tests/unit/test_db_pool.py -v
```

- [ ] **Step 3: config.py에 alias 추가**

`ingestion/config.py`의 `db_pool_size`, `db_max_overflow` 필드에 `alias` 추가:

```python
# 현재 (보안 플랜 적용 후)
db_pool_size: int = Field(default=5, ge=1, le=50)
db_max_overflow: int = Field(default=10, ge=0, le=100)

# 수정 후 — 환경변수명 alias 추가
db_pool_size: int = Field(default=5, ge=1, le=50, alias="DB_POOL_SIZE")
db_max_overflow: int = Field(default=10, ge=0, le=100, alias="DB_MAX_OVERFLOW")
```

> **주의:** `alias` 사용 시 `model_config`에 `populate_by_name=True` 추가 필요:
> ```python
> model_config = SettingsConfigDict(env_file=".env", populate_by_name=True)
> ```

- [ ] **Step 4: 테스트 실행 (PASS)**

```bash
cd ingestion && python -m pytest tests/unit/test_db_pool.py -v
```

- [ ] **Step 5: 커밋**

```bash
git add ingestion/database.py ingestion/config.py ingestion/tests/unit/test_db_pool.py
git commit -m "perf: DB_POOL_SIZE env var support, verify pool_pre_ping settings (PERF-03, PERF-08)"
```

---

## Task 5: 복합 인덱스 Alembic 마이그레이션 (PERF-04)

**Files:**
- Modify: `ingestion/models.py` — 복합 인덱스 정의 추가
- Create: `alembic/versions/XXXX_add_composite_indexes.py`

현재 `ingestion/models.py`의 `Document.__table_args__`:
```python
__table_args__ = (
    Index("idx_documents_source", "source"),
    Index("idx_documents_status", "status"),
    Index("idx_documents_updated", sa_text("updated_at DESC")),
    Index("idx_documents_tags", "tags", postgresql_using="gin"),
)
```

- [ ] **Step 1: models.py에 복합 인덱스 추가**

`ingestion/models.py`의 `Document.__table_args__`에 추가:

```python
# ingestion/models.py — Document.__table_args__ 수정
__table_args__ = (
    # 기존 인덱스 (유지)
    Index("idx_documents_source", "source"),
    Index("idx_documents_status", "status"),
    Index("idx_documents_updated", sa_text("updated_at DESC")),
    Index("idx_documents_tags", "tags", postgresql_using="gin"),

    # 신규 복합 인덱스 (hot query path)
    Index("idx_documents_source_status", "source", "status"),
    Index("idx_documents_status_updated_at", "status", "updated_at"),
    # Partial index: active 문서만
    Index(
        "idx_documents_active_updated_at",
        "updated_at",
        postgresql_where=sa_text("status = 'active'"),
    ),
)
```

- [ ] **Step 2: Alembic 마이그레이션 생성**

```bash
cd /Users/gong-gyuheon/git/knowledge-hub
alembic revision --autogenerate -m "add_composite_indexes_for_ingestion"
```

- [ ] **Step 3: 생성된 마이그레이션 파일 확인 및 수동 보완**

생성된 파일을 열어 인덱스가 올바르게 포함됐는지 확인. partial index를 못 잡으면 수동 추가:

```python
# alembic/versions/XXXX_add_composite_indexes.py
def upgrade() -> None:
    op.create_index(
        "idx_documents_source_status",
        "documents", ["source", "status"]
    )
    op.create_index(
        "idx_documents_status_updated_at",
        "documents", ["status", "updated_at"]
    )
    op.execute(
        "CREATE INDEX CONCURRENTLY idx_documents_active_updated_at "
        "ON documents (updated_at) WHERE status = 'active'"
    )

def downgrade() -> None:
    op.drop_index("idx_documents_active_updated_at", "documents")
    op.drop_index("idx_documents_status_updated_at", "documents")
    op.drop_index("idx_documents_source_status", "documents")
```

- [ ] **Step 4: 마이그레이션 적용 (로컬 DB)**

```bash
docker compose up -d postgres
alembic upgrade head
```
Expected: 마이그레이션 성공

- [ ] **Step 5: 인덱스 확인**

```bash
docker compose exec postgres psql -U khub -d knowledge_hub -c "\d documents"
```
Expected: 새 인덱스 3개 표시

- [ ] **Step 6: 커밋**

```bash
git add ingestion/models.py alembic/versions/
git commit -m "perf: add composite indexes for source_status, status_updated_at (PERF-04)"
```

---

## Task 6: 배치 로그 라이터 (PERF-07)

**Files:**
- Create: `ingestion/utils/batch_log_writer.py`
- Modify: `ingestion/pipeline.py` — BatchLogWriter 사용
- Modify: `ingestion/main.py` — BatchLogWriter 주입
- Create: `ingestion/tests/unit/test_batch_log_writer.py`

현재 `ingestion/pipeline.py`의 IngestionLog 기록 (finally 블록, line 116-130):
```python
# 현재 코드
async with self._session_factory() as log_db:
    async with log_db.begin():
        log_db.add(IngestionLog(
            doc_id=doc_id,
            event_type=event.get("event_type", "unknown"),
            source_event=event,
            processing_ms=elapsed_ms,
            status=result.status,
            error=result.error,
        ))
```
매 문서 처리마다 개별 INSERT 쿼리가 발생한다. BatchLogWriter로 100건 또는 5초마다 일괄 INSERT로 전환한다.

- [ ] **Step 1: 테스트 작성 (RED)**

```python
# ingestion/tests/unit/test_batch_log_writer.py
import pytest
import asyncio
from unittest.mock import AsyncMock


@pytest.mark.asyncio
async def test_batch_log_writer_flushes_on_size():
    """배치 크기 도달 시 자동 flush."""
    mock_session_factory = AsyncMock()
    mock_db = AsyncMock()
    mock_session_factory.return_value.__aenter__ = AsyncMock(return_value=mock_db)
    mock_session_factory.return_value.__aexit__ = AsyncMock(return_value=False)
    mock_db.begin.return_value.__aenter__ = AsyncMock(return_value=None)
    mock_db.begin.return_value.__aexit__ = AsyncMock(return_value=False)
    mock_db.execute = AsyncMock()

    from utils.batch_log_writer import BatchLogWriter
    writer = BatchLogWriter(
        session_factory=mock_session_factory,
        batch_size=3,
        flush_interval=999.0,
    )

    for i in range(3):
        await writer.add_log(
            doc_id=f"doc-{i}",
            event_type="update",
            source_event={},
            processing_ms=100,
            status="processed",
        )

    mock_db.execute.assert_called_once()


@pytest.mark.asyncio
async def test_batch_log_writer_does_not_flush_below_threshold():
    """배치 크기 미달 시 flush 없음."""
    mock_session_factory = AsyncMock()
    mock_db = AsyncMock()
    mock_session_factory.return_value.__aenter__ = AsyncMock(return_value=mock_db)
    mock_session_factory.return_value.__aexit__ = AsyncMock(return_value=False)
    mock_db.begin.return_value.__aenter__ = AsyncMock(return_value=None)
    mock_db.begin.return_value.__aexit__ = AsyncMock(return_value=False)
    mock_db.execute = AsyncMock()

    from utils.batch_log_writer import BatchLogWriter
    writer = BatchLogWriter(
        session_factory=mock_session_factory,
        batch_size=10,
        flush_interval=999.0,
    )

    await writer.add_log(
        doc_id="doc-1",
        event_type="update",
        source_event={},
        processing_ms=100,
        status="processed",
    )

    mock_db.execute.assert_not_called()


@pytest.mark.asyncio
async def test_batch_log_writer_force_flush():
    """force_flush() 호출 시 즉시 flush."""
    mock_session_factory = AsyncMock()
    mock_db = AsyncMock()
    mock_session_factory.return_value.__aenter__ = AsyncMock(return_value=mock_db)
    mock_session_factory.return_value.__aexit__ = AsyncMock(return_value=False)
    mock_db.begin.return_value.__aenter__ = AsyncMock(return_value=None)
    mock_db.begin.return_value.__aexit__ = AsyncMock(return_value=False)
    mock_db.execute = AsyncMock()

    from utils.batch_log_writer import BatchLogWriter
    writer = BatchLogWriter(
        session_factory=mock_session_factory,
        batch_size=100,
        flush_interval=999.0,
    )

    await writer.add_log(
        doc_id="doc-1",
        event_type="update",
        source_event={},
        processing_ms=50,
        status="skipped",
    )

    await writer.force_flush()

    mock_db.execute.assert_called_once()
```

- [ ] **Step 2: 테스트 실행 (FAIL)**

```bash
cd ingestion && python -m pytest tests/unit/test_batch_log_writer.py -v
```
Expected: FAIL — 모듈 없음

- [ ] **Step 3: BatchLogWriter 구현**

```python
# ingestion/utils/batch_log_writer.py
"""배치 로그 라이터: ingestion_logs를 일괄 INSERT로 성능 개선."""
from __future__ import annotations

import asyncio
import logging
import time
from typing import Any

from sqlalchemy import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

logger = logging.getLogger(__name__)


class BatchLogWriter:
    """ingestion_logs를 batch_size 또는 flush_interval마다 일괄 INSERT."""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        batch_size: int = 100,
        flush_interval: float = 5.0,
    ) -> None:
        self._session_factory = session_factory
        self._batch_size = batch_size
        self._flush_interval = flush_interval
        self._batch: list[dict[str, Any]] = []
        self._last_flush = time.monotonic()
        self._lock = asyncio.Lock()

    async def add_log(
        self,
        *,
        doc_id: str,
        event_type: str,
        source_event: dict,
        processing_ms: int,
        status: str,
        error: str | None = None,
    ) -> None:
        """로그 항목을 배치에 추가. 필요 시 자동 flush."""
        async with self._lock:
            self._batch.append({
                "doc_id": doc_id,
                "event_type": event_type,
                "source_event": source_event,
                "processing_ms": processing_ms,
                "status": status,
                "error": error,
            })

            should_flush = (
                len(self._batch) >= self._batch_size
                or (time.monotonic() - self._last_flush) >= self._flush_interval
            )

            if should_flush:
                await self._flush()

    async def force_flush(self) -> None:
        """남아있는 배치를 즉시 flush."""
        async with self._lock:
            await self._flush()

    async def _flush(self) -> None:
        """배치를 DB에 INSERT. _lock 보유 상태에서 호출."""
        if not self._batch:
            return

        batch = self._batch.copy()
        self._batch.clear()
        self._last_flush = time.monotonic()

        try:
            from models import IngestionLog
            async with self._session_factory() as db:
                async with db.begin():
                    await db.execute(insert(IngestionLog), batch)
            logger.debug("BatchLogWriter flushed %d logs", len(batch))
        except Exception:
            logger.exception("BatchLogWriter flush failed, %d logs lost", len(batch))
```

- [ ] **Step 4: 테스트 실행 (PASS)**

```bash
cd ingestion && python -m pytest tests/unit/test_batch_log_writer.py -v
```
Expected: 3 tests PASS

- [ ] **Step 5: pipeline.py에 BatchLogWriter 지원 추가**

`ingestion/pipeline.py`의 `Pipeline` 클래스 수정:

```python
# pipeline.py — Pipeline.__init__ 시그니처에 log_writer 추가
# 현재 코드
class Pipeline:
    def __init__(
        self,
        chunk_fn: ChunkFn,
        embed_fn: EmbedFn,
        tag_fn: TagFn,
        store_fn: StoreFn,
        session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        self._chunk_fn = chunk_fn
        self._embed_fn = embed_fn
        self._tag_fn = tag_fn
        self._store_fn = store_fn
        self._session_factory = session_factory
        self._hash_cache = HashCache(max_size=10_000, ttl=300)

# 수정 후 — log_writer 파라미터 추가
from utils.batch_log_writer import BatchLogWriter  # 상단 import에 추가

class Pipeline:
    def __init__(
        self,
        chunk_fn: ChunkFn,
        embed_fn: EmbedFn,
        tag_fn: TagFn,
        store_fn: StoreFn,
        session_factory: async_sessionmaker[AsyncSession],
        log_writer: "BatchLogWriter | None" = None,
    ) -> None:
        self._chunk_fn = chunk_fn
        self._embed_fn = embed_fn
        self._tag_fn = tag_fn
        self._store_fn = store_fn
        self._session_factory = session_factory
        self._hash_cache = HashCache(max_size=10_000, ttl=300)
        self._log_writer = log_writer
```

`pipeline.py` finally 블록의 IngestionLog 기록 부분 교체:

```python
# 수정 전 (현재 코드, pipeline.py finally 블록)
async with self._session_factory() as log_db:
    async with log_db.begin():
        log_db.add(IngestionLog(
            doc_id=doc_id,
            event_type=event.get("event_type", "unknown"),
            source_event=event,
            processing_ms=elapsed_ms,
            status=result.status,
            error=result.error,
        ))

# 수정 후
if self._log_writer is not None:
    await self._log_writer.add_log(
        doc_id=doc_id,
        event_type=event.get("event_type", "unknown"),
        source_event=event,
        processing_ms=elapsed_ms,
        status=result.status,
        error=result.error,
    )
else:
    async with self._session_factory() as log_db:
        async with log_db.begin():
            log_db.add(IngestionLog(
                doc_id=doc_id,
                event_type=event.get("event_type", "unknown"),
                source_event=event,
                processing_ms=elapsed_ms,
                status=result.status,
                error=result.error,
            ))
```

- [ ] **Step 6: main.py에서 Pipeline 생성 시 BatchLogWriter 전달**

`ingestion/main.py`의 `main()` 함수에서 Pipeline 생성 부분 수정:

```python
# 현재 코드 (main.py:129-135)
pipeline = Pipeline(
    chunk_fn=chunker.chunk,
    embed_fn=embedder.embed,
    tag_fn=tagger.tag,
    store_fn=store.upsert,
    session_factory=async_session_factory,
)

# 수정 후
from utils.batch_log_writer import BatchLogWriter

log_writer = BatchLogWriter(
    session_factory=async_session_factory,
    batch_size=100,
    flush_interval=5.0,
)
pipeline = Pipeline(
    chunk_fn=chunker.chunk,
    embed_fn=embedder.embed,
    tag_fn=tagger.tag,
    store_fn=store.upsert,
    session_factory=async_session_factory,
    log_writer=log_writer,
)
```

- [ ] **Step 7: 전체 unit 테스트 실행**

```bash
cd ingestion && python -m pytest tests/unit/ -v
```
Expected: 모든 테스트 PASS

- [ ] **Step 8: 커밋**

```bash
git add ingestion/utils/batch_log_writer.py ingestion/pipeline.py ingestion/main.py ingestion/tests/unit/test_batch_log_writer.py
git commit -m "perf: add BatchLogWriter for batched ingestion_logs INSERT (PERF-07)"
```

---

## 검증

전체 최적화 완료 후 테스트 실행:

```bash
cd ingestion
python -m pytest tests/unit/ -v --tb=short
python -m pytest tests/integration/ -v --tb=short  # Docker 필요
```

## 성능 측정 기준

| 지표 | 기준 (현재) | 목표 |
|------|------------|------|
| 처리량 | 10 docs/min | 50 docs/min |
| P95 레이턴시 | 30s | 5s |
| DB 쿼리 (문서당) | ~5회 | ~2회 (캐시 히트 시) |
| 청크 INSERT 방식 | DELETE+INSERT 전체 | Diff 기반 (변경분만) |
| 로그 INSERT | 건별 | 배치 100건 |
