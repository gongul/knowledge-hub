# Ingestion 서비스 구현 계획

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Redis Streams에서 이벤트를 소비하여 Notion/GitHub 문서를 Fetch → Chunk → Embed → Tag → DB 저장하는 ingestion 워커 서비스를 구현한다.

**Architecture:** Fetcher Strategy 패턴으로 소스별 fetch를 교체 가능하게 분리하고, Pipeline은 Protocol 타입의 callable을 주입받아 테스트 시 mock으로 교체한다. async_sessionmaker를 주입하여 매 run() 호출마다 독립된 DB 세션을 사용한다. embed와 tag는 asyncio.gather로 병렬 처리하며, Notion 블록 형제 노드도 병렬 fetch한다.

**Tech Stack:** Python 3.13, SQLAlchemy 2.0 async, asyncpg, pgvector, httpx, tenacity, tiktoken, openai, anthropic, redis[hiredis], alembic, pytest, testcontainers

---

## 파일 맵

| 파일 | 동작 | 비고 |
|------|------|------|
| `pyproject.toml` | 의존성 추가 | 수정 |
| `ingestion/schemas.py` | NormalizedDocument, ChunkData, EmbeddedChunk, TagResult | 신규 |
| `ingestion/config.py` | pydantic-settings v2 Settings | 신규 |
| `ingestion/models.py` | Document, Chunk(ORM), IngestionLog SQLAlchemy 모델 | 신규 |
| `ingestion/database.py` | async_session_factory | 신규 |
| `ingestion/chunker.py` | 헤딩 분할 + tiktoken 토큰 카운트 | 신규 |
| `ingestion/fetchers/__init__.py` | 빈 파일 | 신규 |
| `ingestion/fetchers/base.py` | BaseFetcher ABC | 신규 |
| `ingestion/fetchers/notion.py` | Notion 블록 재귀 + 형제 병렬 fetch | 신규 |
| `ingestion/fetchers/github.py` | GitHub 이슈 + 댓글 fetch | 신규 |
| `ingestion/embedder.py` | 배치 분할 병렬 임베딩 | 신규 |
| `ingestion/tagger.py` | 2000토큰 truncation + Claude API | 신규 |
| `ingestion/store.py` | bulk INSERT + 단일 트랜잭션 | 신규 |
| `ingestion/pipeline.py` | Pipeline 클래스 + Protocol 정의 | 신규 |
| `ingestion/worker.py` | Worker 클래스 + debounce | 신규 |
| `ingestion/main.py` | 폴링 루프 + DLQ + lifecycle | 신규 |
| `alembic.ini` + `alembic/` | Alembic 마이그레이션 | 신규 |

---

### Task 1: 의존성 추가

**Files:**
- Modify: `pyproject.toml`

- [ ] **Step 1: pyproject.toml에 ingestion 의존성 추가**

```toml
[project]
name = "knowledge-hub"
version = "0.1.0"
requires-python = ">=3.13"

dependencies = [
    "fastapi>=0.110",
    "uvicorn[standard]>=0.27",
    "redis[hiredis]>=5.0",
    "pydantic-settings>=2.0",
    # ingestion
    "sqlalchemy[asyncio]>=2.0",
    "asyncpg>=0.29",
    "pgvector>=0.3",
    "alembic>=1.13",
    "httpx>=0.27",
    "openai>=1.30",
    "anthropic>=0.28",
    "tenacity>=8.3",
    "tiktoken>=0.7",
]

[tool.setuptools.packages.find]
where = ["."]
include = ["webhook*", "ingestion*", "query*", "alembic*"]

[build-system]
requires = ["setuptools>=68.0"]
build-backend = "setuptools.build_meta"

[project.optional-dependencies]
dev = [
    "pytest>=8.0",
    "pytest-asyncio>=0.23",
    "pytest-cov>=4.0",
    "httpx>=0.27",
]
test = [
    "pytest>=8.0",
    "pytest-asyncio>=0.23",
    "pytest-cov>=4.0",
    "httpx>=0.27",
    "testcontainers[redis]>=4.0",
    "testcontainers[postgres]>=4.0",
]

[tool.pytest.ini_options]
asyncio_mode = "auto"
testpaths = [
    "webhook/tests",
    "ingestion/tests",
    "query/tests",
    "tests/e2e",
]
pythonpath = ["webhook", "ingestion", "query"]
markers = [
    "e2e: marks tests as end-to-end (deselect with '-m \"not e2e\"')",
    "unit: marks tests as unit tests (fast, no external dependencies)",
    "integration: marks tests as integration tests (requires external services)",
]

[tool.ruff]
target-version = "py313"
line-length = 100
```

- [ ] **Step 2: 의존성 설치**

```bash
pip install -e ".[dev]"
```

Expected: 패키지 설치 완료, 오류 없음

- [ ] **Step 3: 커밋**

```bash
git add pyproject.toml
git commit -m "chore: Ingestion 의존성 추가"
```

---

### Task 2: schemas.py — 파이프라인 데이터 구조

**Files:**
- Create: `ingestion/schemas.py`

- [ ] **Step 1: schemas.py 작성**

```python
# ingestion/schemas.py
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime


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
    vector: list[float]   # 항상 1536차원


@dataclass(frozen=True)
class TagResult:
    tags: list[str]       # 키워드 최대 5개
    category: str | None
```

- [ ] **Step 2: import 확인**

```bash
cd ingestion && python -c "from schemas import NormalizedDocument, ChunkData, EmbeddedChunk, TagResult; print('OK')"
```

Expected: `OK`

- [ ] **Step 3: 커밋**

```bash
git add ingestion/schemas.py
git commit -m "feat: Ingestion schemas.py 추가"
```

---

### Task 3: config.py + models.py + database.py

**Files:**
- Create: `ingestion/config.py`
- Create: `ingestion/models.py`
- Create: `ingestion/database.py`

- [ ] **Step 1: config.py 작성**

```python
# ingestion/config.py
import socket
from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env")

    database_url: str
    db_pool_size: int = 5
    db_max_overflow: int = 10
    embedding_dimension: int = 1536
    embed_batch_size: int = 100
    tagger_max_tokens: int = 2000
    process_concurrency: int = 5

    redis_url: str = "redis://localhost:6379"
    consumer_name: str = Field(default_factory=socket.gethostname)

    notion_api_key: str
    notion_api_base: str = "https://api.notion.com/v1"
    github_token: str
    github_api_base: str = "https://api.github.com"

    openai_api_key: str
    openai_embedding_model: str = "text-embedding-3-small"
    anthropic_api_key: str
    anthropic_model: str = "claude-sonnet-4-6"


settings = Settings()
```

- [ ] **Step 2: models.py 작성**

```python
# ingestion/models.py
import os
from datetime import datetime

from pgvector.sqlalchemy import Vector
from sqlalchemy import (
    ARRAY,
    JSON,
    Column,
    DateTime,
    Index,
    Integer,
    String,
    Text,
    text as sa_text,
)
from sqlalchemy.orm import DeclarativeBase

EMBEDDING_DIMENSION = int(os.getenv("EMBEDDING_DIMENSION", "1536"))


class Base(DeclarativeBase):
    pass


class Document(Base):
    __tablename__ = "documents"

    doc_id = Column(String, primary_key=True)
    source = Column(String, nullable=False)
    source_url = Column(Text, nullable=False)
    title = Column(Text, nullable=False)
    author = Column(String, nullable=True)
    tags = Column(ARRAY(String), default=[])
    category = Column(String, nullable=True)
    content_hash = Column(String(64), nullable=False)
    content_markdown = Column(Text, nullable=False)
    status = Column(String, default="active")
    created_at = Column(DateTime, nullable=False)
    updated_at = Column(DateTime, nullable=False)
    indexed_at = Column(DateTime, default=datetime.utcnow)
    chunk_count = Column(Integer, default=0)
    metadata_ = Column("metadata", JSON, default={})

    __table_args__ = (
        Index("idx_documents_source", "source"),
        Index("idx_documents_status", "status"),
        Index("idx_documents_updated", sa_text("updated_at DESC")),
        Index("idx_documents_tags", "tags", postgresql_using="gin"),
    )


class Chunk(Base):
    __tablename__ = "chunks"

    id = Column(String, primary_key=True)
    doc_id = Column(String, nullable=False, index=True)
    chunk_index = Column(Integer, nullable=False)
    text = Column(Text, nullable=False)
    heading_context = Column(String, nullable=True)
    embedding = Column(Vector(EMBEDDING_DIMENSION))
    token_count = Column(Integer, nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow)

    __table_args__ = (Index("idx_chunks_doc_id", "doc_id"),)


class IngestionLog(Base):
    __tablename__ = "ingestion_logs"

    id = Column(Integer, primary_key=True, autoincrement=True)
    doc_id = Column(String, nullable=True)
    event_type = Column(String, nullable=False)
    source_event = Column(JSON, nullable=False)
    processing_ms = Column(Integer, nullable=True)
    status = Column(String, default="success")
    error = Column(Text, nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow)
```

- [ ] **Step 3: database.py 작성**

```python
# ingestion/database.py
from contextlib import asynccontextmanager

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from config import settings

engine = create_async_engine(
    settings.database_url,
    echo=False,
    pool_size=settings.db_pool_size,
    max_overflow=settings.db_max_overflow,
)

async_session_factory = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)


@asynccontextmanager
async def get_session():
    async with async_session_factory() as session:
        async with session.begin():
            yield session
```

- [ ] **Step 4: import 확인 (DB 연결 없이)**

```bash
cd ingestion && python -c "from models import Document, Chunk, IngestionLog; print('OK')"
```

Expected: `OK`

- [ ] **Step 5: 커밋**

```bash
git add ingestion/config.py ingestion/models.py ingestion/database.py
git commit -m "feat: Ingestion config, models, database 추가"
```

---

### Task 4: Alembic 마이그레이션 설정

**Files:**
- Create: `alembic.ini`
- Create: `alembic/env.py`
- Create: `alembic/versions/001_initial.py`

- [ ] **Step 1: Alembic 초기화**

```bash
cd /Users/gong-gyuheon/git/knowledge-hub
alembic init alembic
```

Expected: `alembic/` 디렉토리와 `alembic.ini` 생성

- [ ] **Step 2: alembic.ini DB URL 설정**

`alembic.ini`에서 아래 줄을 찾아 수정:
```ini
sqlalchemy.url = postgresql+asyncpg://khub:khub_local@localhost:5432/knowledge_hub
```

- [ ] **Step 3: alembic/env.py 수정**

```python
# alembic/env.py
import asyncio
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "ingestion"))

from alembic import context
from sqlalchemy.ext.asyncio import create_async_engine

from models import Base

config = context.config
target_metadata = Base.metadata


def run_migrations_offline() -> None:
    url = config.get_main_option("sqlalchemy.url")
    context.configure(url=url, target_metadata=target_metadata, literal_binds=True)
    with context.begin_transaction():
        context.run_migrations()


async def run_migrations_online() -> None:
    url = config.get_main_option("sqlalchemy.url")
    connectable = create_async_engine(url)
    async with connectable.connect() as connection:
        await connection.run_sync(
            lambda conn: context.configure(conn, target_metadata=target_metadata)
        )
        async with connection.begin():
            await connection.run_sync(lambda _: context.run_migrations())
    await connectable.dispose()


if context.is_offline_mode():
    run_migrations_offline()
else:
    asyncio.run(run_migrations_online())
```

- [ ] **Step 4: 초기 마이그레이션 파일 작성 (`alembic/versions/001_initial.py`)**

```python
# alembic/versions/001_initial.py
"""initial schema

Revision ID: 001
Revises:
Create Date: 2026-04-16
"""
from alembic import op

revision = "001"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("CREATE EXTENSION IF NOT EXISTS vector")

    op.execute("""
        CREATE TABLE documents (
            doc_id VARCHAR PRIMARY KEY,
            source VARCHAR NOT NULL,
            source_url TEXT NOT NULL,
            title TEXT NOT NULL,
            author VARCHAR,
            tags VARCHAR[] DEFAULT '{}',
            category VARCHAR,
            content_hash VARCHAR(64) NOT NULL,
            content_markdown TEXT NOT NULL,
            status VARCHAR DEFAULT 'active',
            created_at TIMESTAMP NOT NULL,
            updated_at TIMESTAMP NOT NULL,
            indexed_at TIMESTAMP DEFAULT now(),
            chunk_count INTEGER DEFAULT 0,
            metadata JSON DEFAULT '{}'
        )
    """)
    op.execute("CREATE INDEX idx_documents_source ON documents(source)")
    op.execute("CREATE INDEX idx_documents_status ON documents(status)")
    op.execute("CREATE INDEX idx_documents_updated ON documents(updated_at DESC)")
    op.execute("CREATE INDEX idx_documents_tags ON documents USING gin(tags)")

    op.execute("""
        CREATE TABLE chunks (
            id VARCHAR PRIMARY KEY,
            doc_id VARCHAR NOT NULL,
            chunk_index INTEGER NOT NULL,
            text TEXT NOT NULL,
            heading_context VARCHAR,
            embedding vector(1536),
            token_count INTEGER,
            created_at TIMESTAMP DEFAULT now()
        )
    """)
    op.execute("CREATE INDEX idx_chunks_doc_id ON chunks(doc_id)")
    op.execute("""
        CREATE INDEX idx_chunks_embedding_hnsw ON chunks
        USING hnsw (embedding vector_cosine_ops)
        WITH (m = 16, ef_construction = 200)
    """)
    op.execute("""
        ALTER TABLE chunks ADD COLUMN text_tsv TSVECTOR
        GENERATED ALWAYS AS (to_tsvector('simple', text)) STORED
    """)
    op.execute("CREATE INDEX idx_chunks_fts ON chunks USING GIN(text_tsv)")

    op.execute("""
        CREATE TABLE ingestion_logs (
            id SERIAL PRIMARY KEY,
            doc_id VARCHAR,
            event_type VARCHAR NOT NULL,
            source_event JSON NOT NULL,
            processing_ms INTEGER,
            status VARCHAR DEFAULT 'success',
            error TEXT,
            created_at TIMESTAMP DEFAULT now()
        )
    """)


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS ingestion_logs")
    op.execute("DROP TABLE IF EXISTS chunks")
    op.execute("DROP TABLE IF EXISTS documents")
    op.execute("DROP EXTENSION IF EXISTS vector")
```

- [ ] **Step 5: 마이그레이션 실행 (Docker DB 필요)**

```bash
docker compose up -d postgres
alembic upgrade head
```

Expected:
```
Running upgrade  -> 001, initial schema
```

- [ ] **Step 6: 커밋**

```bash
git add alembic.ini alembic/
git commit -m "feat: Alembic 초기 마이그레이션 설정"
```

---

### Task 5: chunker.py (TDD)

**Files:**
- Modify: `ingestion/tests/unit/test_chunker.py`
- Create: `ingestion/chunker.py`

- [ ] **Step 1: 실패 테스트 작성**

```python
# ingestion/tests/unit/test_chunker.py
from datetime import datetime

import pytest

from chunker import chunk
from schemas import ChunkData, NormalizedDocument


def _make_doc(content: str) -> NormalizedDocument:
    return NormalizedDocument(
        doc_id="test_1",
        source="notion",
        source_url="http://example.com",
        title="Test",
        content_markdown=content,
        author=None,
        created_at=datetime(2024, 1, 1),
        updated_at=datetime(2024, 1, 1),
    )


@pytest.mark.unit
def test_heading_split():
    doc = _make_doc("# Section A\nfoo bar\n## Section B\nbaz qux")
    chunks = chunk(doc, max_tokens=1000)
    assert len(chunks) == 2
    assert "Section A" in chunks[0].text
    assert "Section B" in chunks[1].text


@pytest.mark.unit
def test_chunk_type():
    doc = _make_doc("# H1\nsome text")
    result = chunk(doc)
    assert all(isinstance(c, ChunkData) for c in result)
    assert all(c.doc_id == "test_1" for c in result)


@pytest.mark.unit
def test_chunk_index_sequential():
    doc = _make_doc("# A\ntxt\n## B\ntxt\n### C\ntxt")
    chunks = chunk(doc)
    assert [c.chunk_index for c in chunks] == list(range(len(chunks)))


@pytest.mark.unit
def test_overlap_prepends_previous_tail():
    # 두 청크가 있을 때 두 번째 청크는 첫 번째의 끝 20%를 포함해야 함
    doc = _make_doc("# A\n" + "word " * 50 + "\n## B\n" + "word " * 50)
    chunks = chunk(doc, max_tokens=100, overlap=0.2)
    # 두 번째 청크 텍스트는 첫 번째 청크 텍스트 일부를 포함
    assert len(chunks) >= 2
    first_words = chunks[0].text.split()
    second_text = chunks[1].text
    # 첫 번째 청크 마지막 단어들이 두 번째 청크 앞부분에 나타나야 함
    overlap_words = first_words[int(len(first_words) * 0.8):]
    assert any(w in second_text for w in overlap_words[:3])


@pytest.mark.unit
def test_min_token_merge():
    # 10토큰 미만 청크는 이전 청크에 병합
    doc = _make_doc("# Long Section\n" + "word " * 200 + "\n## Tiny\nok")
    chunks = chunk(doc, max_tokens=500, overlap=0.0)
    # "Tiny" 섹션은 너무 짧아서 이전 청크에 병합됨
    assert not any(c.text.strip() == "## Tiny\nok" for c in chunks)


@pytest.mark.unit
def test_long_section_paragraph_split():
    # 단일 섹션이 max_tokens 초과 시 문단 기준으로 분할
    para1 = "word " * 600
    para2 = "word " * 600
    doc = _make_doc(f"# Long\n{para1}\n\n{para2}")
    chunks = chunk(doc, max_tokens=700)
    assert len(chunks) >= 2


@pytest.mark.unit
def test_no_heading_returns_single_chunk():
    doc = _make_doc("Just plain text without any headings.")
    chunks = chunk(doc)
    assert len(chunks) == 1
    assert "Just plain text" in chunks[0].text
```

- [ ] **Step 2: 테스트 실행 — 실패 확인**

```bash
cd /Users/gong-gyuheon/git/knowledge-hub
pytest ingestion/tests/unit/test_chunker.py -v
```

Expected: `ModuleNotFoundError: No module named 'chunker'`

- [ ] **Step 3: chunker.py 구현**

```python
# ingestion/chunker.py
from __future__ import annotations

import re
import uuid

from schemas import ChunkData, NormalizedDocument

try:
    import tiktoken
    _enc = tiktoken.get_encoding("cl100k_base")

    def _count_tokens(text: str) -> int:
        return len(_enc.encode(text))

except ImportError:
    def _count_tokens(text: str) -> int:
        return len(text.split())


_HEADING_RE = re.compile(r"^#{1,3} .+", re.MULTILINE)
_MIN_TOKENS = 100


def chunk(
    doc: NormalizedDocument,
    max_tokens: int = 1000,
    overlap: float = 0.2,
) -> list[ChunkData]:
    sections = _split_by_heading(doc.content_markdown)
    raw_chunks: list[str] = []

    for section in sections:
        if _count_tokens(section) > max_tokens:
            raw_chunks.extend(_split_by_paragraph(section, max_tokens))
        else:
            raw_chunks.append(section)

    raw_chunks = _merge_small(raw_chunks)
    return _apply_overlap_and_build(raw_chunks, doc.doc_id, overlap)


def _split_by_heading(text: str) -> list[str]:
    positions = [m.start() for m in _HEADING_RE.finditer(text)]
    if not positions:
        return [text.strip()] if text.strip() else []

    sections: list[str] = []
    if positions[0] > 0:
        prefix = text[: positions[0]].strip()
        if prefix:
            sections.append(prefix)

    for i, pos in enumerate(positions):
        end = positions[i + 1] if i + 1 < len(positions) else len(text)
        section = text[pos:end].strip()
        if section:
            sections.append(section)

    return sections


def _split_by_paragraph(text: str, max_tokens: int) -> list[str]:
    paragraphs = [p.strip() for p in text.split("\n\n") if p.strip()]
    chunks: list[str] = []
    current = ""

    for para in paragraphs:
        candidate = (current + "\n\n" + para).strip() if current else para
        if _count_tokens(candidate) <= max_tokens:
            current = candidate
        else:
            if current:
                chunks.append(current)
            current = para

    if current:
        chunks.append(current)

    return chunks if chunks else [text]


def _merge_small(chunks: list[str]) -> list[str]:
    if not chunks:
        return []

    result = [chunks[0]]
    for c in chunks[1:]:
        if _count_tokens(c) < _MIN_TOKENS:
            result[-1] = result[-1] + "\n\n" + c
        else:
            result.append(c)

    return result


def _apply_overlap_and_build(
    raw: list[str],
    doc_id: str,
    overlap: float,
) -> list[ChunkData]:
    result: list[ChunkData] = []

    for i, text in enumerate(raw):
        if i > 0 and overlap > 0:
            prev_words = raw[i - 1].split()
            tail_count = max(1, int(len(prev_words) * overlap))
            tail = " ".join(prev_words[-tail_count:])
            text = tail + "\n" + text

        result.append(
            ChunkData(
                id=str(uuid.uuid4()),
                doc_id=doc_id,
                chunk_index=i,
                text=text,
            )
        )

    return result
```

- [ ] **Step 4: 테스트 통과 확인**

```bash
pytest ingestion/tests/unit/test_chunker.py -v
```

Expected: 7개 테스트 모두 PASSED

- [ ] **Step 5: 커밋**

```bash
git add ingestion/chunker.py ingestion/tests/unit/test_chunker.py
git commit -m "feat: chunker.py — 헤딩 기반 분할 + tiktoken"
```

---

### Task 6: fetchers/ (base + notion + github) (TDD)

**Files:**
- Create: `ingestion/fetchers/__init__.py`
- Create: `ingestion/fetchers/base.py`
- Create: `ingestion/fetchers/notion.py`
- Create: `ingestion/fetchers/github.py`
- Create: `ingestion/tests/unit/test_notion_fetcher.py`
- Create: `ingestion/tests/unit/test_github_fetcher.py`

- [ ] **Step 1: 실패 테스트 작성 (Notion)**

```python
# ingestion/tests/unit/test_notion_fetcher.py
import json
from datetime import datetime

import httpx
import pytest

from fetchers.notion import NotionFetcher
from schemas import NormalizedDocument


def _make_page_response(page_id: str) -> dict:
    return {
        "object": "page",
        "id": page_id,
        "url": f"https://www.notion.so/{page_id}",
        "properties": {
            "title": {"title": [{"plain_text": "My Notion Page"}]}
        },
        "created_time": "2024-01-01T00:00:00.000Z",
        "last_edited_time": "2024-01-02T00:00:00.000Z",
        "created_by": {"object": "user", "id": "user1"},
    }


def _make_blocks_response(blocks: list[dict]) -> dict:
    return {"results": blocks, "has_more": False}


def _notion_handler(request: httpx.Request) -> httpx.Response:
    path = request.url.path
    if "/pages/" in path:
        page_id = path.split("/pages/")[1].strip("/")
        return httpx.Response(200, json=_make_page_response(page_id))
    if "/blocks/" in path and "/children" in path:
        return httpx.Response(
            200,
            json=_make_blocks_response([
                {
                    "object": "block",
                    "type": "paragraph",
                    "paragraph": {"rich_text": [{"plain_text": "Hello Notion"}]},
                    "has_children": False,
                }
            ]),
        )
    return httpx.Response(404)


@pytest.mark.unit
async def test_notion_fetch_returns_normalized_doc():
    transport = httpx.MockTransport(_notion_handler)
    async with httpx.AsyncClient(
        transport=transport, base_url="https://api.notion.com/v1"
    ) as client:
        fetcher = NotionFetcher(client)
        event = {
            "source": "notion",
            "event_type": "page.updated",
            "payload": {"data": {"id": "abc123", "url": "https://notion.so/abc123"}},
        }
        doc = await fetcher.fetch(event)

    assert isinstance(doc, NormalizedDocument)
    assert doc.doc_id == "notion_abc123"
    assert doc.source == "notion"
    assert doc.title == "My Notion Page"
    assert "Hello Notion" in doc.content_markdown


@pytest.mark.unit
async def test_notion_fetch_doc_id_format():
    transport = httpx.MockTransport(_notion_handler)
    async with httpx.AsyncClient(
        transport=transport, base_url="https://api.notion.com/v1"
    ) as client:
        fetcher = NotionFetcher(client)
        event = {
            "source": "notion",
            "event_type": "page.updated",
            "payload": {"data": {"id": "xyz999"}},
        }
        doc = await fetcher.fetch(event)

    assert doc.doc_id == "notion_xyz999"
```

- [ ] **Step 2: 실패 테스트 작성 (GitHub)**

```python
# ingestion/tests/unit/test_github_fetcher.py
import httpx
import pytest

from fetchers.github import GitHubFetcher
from schemas import NormalizedDocument


def _github_handler(request: httpx.Request) -> httpx.Response:
    if "/comments" in request.url.path:
        return httpx.Response(200, json=[
            {"body": "First comment", "user": {"login": "commenter1"}},
        ])
    return httpx.Response(404)


@pytest.mark.unit
async def test_github_fetch_combines_body_and_comments():
    transport = httpx.MockTransport(_github_handler)
    async with httpx.AsyncClient(
        transport=transport, base_url="https://api.github.com"
    ) as client:
        fetcher = GitHubFetcher(client)
        event = {
            "source": "github",
            "event_type": "issues.opened",
            "payload": {
                "issue": {
                    "id": 456,
                    "number": 42,
                    "title": "Bug report",
                    "body": "This is a bug",
                    "html_url": "https://github.com/org/repo/issues/42",
                    "user": {"login": "reporter"},
                    "created_at": "2024-01-01T00:00:00Z",
                    "updated_at": "2024-01-02T00:00:00Z",
                },
                "repository": {"full_name": "org/repo"},
            },
        }
        doc = await fetcher.fetch(event)

    assert doc.doc_id == "github_issue_456"
    assert doc.source == "github"
    assert doc.title == "Bug report"
    assert "This is a bug" in doc.content_markdown
    assert "First comment" in doc.content_markdown


@pytest.mark.unit
async def test_github_fetch_no_comments():
    def no_comments_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=[])

    transport = httpx.MockTransport(no_comments_handler)
    async with httpx.AsyncClient(
        transport=transport, base_url="https://api.github.com"
    ) as client:
        fetcher = GitHubFetcher(client)
        event = {
            "source": "github",
            "event_type": "issues.opened",
            "payload": {
                "issue": {
                    "id": 789,
                    "number": 10,
                    "title": "Feature request",
                    "body": "Please add X",
                    "html_url": "https://github.com/org/repo/issues/10",
                    "user": {"login": "user1"},
                    "created_at": "2024-01-01T00:00:00Z",
                    "updated_at": "2024-01-01T00:00:00Z",
                },
                "repository": {"full_name": "org/repo"},
            },
        }
        doc = await fetcher.fetch(event)

    assert "Please add X" in doc.content_markdown
```

- [ ] **Step 3: 테스트 실행 — 실패 확인**

```bash
pytest ingestion/tests/unit/test_notion_fetcher.py ingestion/tests/unit/test_github_fetcher.py -v
```

Expected: `ModuleNotFoundError: No module named 'fetchers'`

- [ ] **Step 4: fetchers/base.py + __init__.py 작성**

```python
# ingestion/fetchers/__init__.py
```

```python
# ingestion/fetchers/base.py
from abc import ABC, abstractmethod

import httpx

from schemas import NormalizedDocument


class BaseFetcher(ABC):
    def __init__(self, client: httpx.AsyncClient) -> None:
        self._client = client

    @abstractmethod
    async def fetch(self, event_payload: dict) -> NormalizedDocument: ...
```

- [ ] **Step 5: fetchers/notion.py 작성**

```python
# ingestion/fetchers/notion.py
from __future__ import annotations

import asyncio
from datetime import datetime, timezone

import httpx
from tenacity import retry, stop_after_attempt, wait_exponential

from fetchers.base import BaseFetcher
from schemas import NormalizedDocument


class NotionFetcher(BaseFetcher):
    async def fetch(self, event_payload: dict) -> NormalizedDocument:
        payload = event_payload["payload"]
        page_id: str = payload["data"]["id"]

        page = await self._fetch_page(page_id)
        content_md = await self._fetch_recursive(page_id)

        title = _extract_title(page)
        author = page.get("created_by", {}).get("id")
        source_url = page.get("url", payload["data"].get("url", ""))
        created_at = _parse_dt(page.get("created_time", ""))
        updated_at = _parse_dt(page.get("last_edited_time", ""))

        return NormalizedDocument(
            doc_id=f"notion_{page_id}",
            source="notion",
            source_url=source_url,
            title=title,
            content_markdown=content_md,
            author=author,
            created_at=created_at,
            updated_at=updated_at,
        )

    @retry(stop=stop_after_attempt(3), wait=wait_exponential(multiplier=1, min=2, max=30))
    async def _fetch_page(self, page_id: str) -> dict:
        resp = await self._client.get(f"/pages/{page_id}")
        resp.raise_for_status()
        return resp.json()

    @retry(stop=stop_after_attempt(3), wait=wait_exponential(multiplier=1, min=2, max=30))
    async def _fetch_block_children(self, block_id: str) -> list[dict]:
        resp = await self._client.get(
            f"/blocks/{block_id}/children", params={"page_size": 100}
        )
        resp.raise_for_status()
        return resp.json()["results"]

    async def _fetch_recursive(self, block_id: str) -> str:
        children = await self._fetch_block_children(block_id)
        markdowns = await asyncio.gather(*[self._block_to_markdown(c) for c in children])
        return "\n".join(m for m in markdowns if m)

    async def _block_to_markdown(self, block: dict) -> str:
        md = _block_to_text(block)
        if block.get("has_children"):
            children_md = await self._fetch_recursive(block["id"])
            if children_md:
                md = md + "\n" + children_md
        return md


def _rich_text_to_str(rich_texts: list[dict]) -> str:
    return "".join(rt["plain_text"] for rt in rich_texts)


def _block_to_text(block: dict) -> str:
    t = block["type"]
    if t == "paragraph":
        return _rich_text_to_str(block["paragraph"]["rich_text"])
    if t == "heading_1":
        return "# " + _rich_text_to_str(block["heading_1"]["rich_text"])
    if t == "heading_2":
        return "## " + _rich_text_to_str(block["heading_2"]["rich_text"])
    if t == "heading_3":
        return "### " + _rich_text_to_str(block["heading_3"]["rich_text"])
    if t == "bulleted_list_item":
        return "- " + _rich_text_to_str(block["bulleted_list_item"]["rich_text"])
    if t == "numbered_list_item":
        return "1. " + _rich_text_to_str(block["numbered_list_item"]["rich_text"])
    if t == "code":
        lang = block["code"].get("language", "")
        text = _rich_text_to_str(block["code"]["rich_text"])
        return f"```{lang}\n{text}\n```"
    if t == "quote":
        return "> " + _rich_text_to_str(block["quote"]["rich_text"])
    return ""


def _extract_title(page: dict) -> str:
    props = page.get("properties", {})
    title_prop = props.get("title") or props.get("Name") or props.get("Title")
    if title_prop and title_prop.get("title"):
        return _rich_text_to_str(title_prop["title"])
    return "(Untitled)"


def _parse_dt(iso: str) -> datetime:
    if not iso:
        from datetime import timezone
        return datetime.now(timezone.utc).replace(tzinfo=None)
    dt = datetime.fromisoformat(iso.replace("Z", "+00:00"))
    return dt.astimezone(timezone.utc).replace(tzinfo=None)
```

- [ ] **Step 6: fetchers/github.py 작성**

```python
# ingestion/fetchers/github.py
from __future__ import annotations

from datetime import datetime, timezone

from tenacity import retry, stop_after_attempt, wait_exponential

from fetchers.base import BaseFetcher
from schemas import NormalizedDocument


class GitHubFetcher(BaseFetcher):
    async def fetch(self, event_payload: dict) -> NormalizedDocument:
        payload = event_payload["payload"]
        issue = payload["issue"]
        repo_name: str = payload["repository"]["full_name"]

        issue_id = issue["id"]
        issue_number = issue["number"]
        title = issue["title"]
        body = issue.get("body") or ""
        html_url = issue["html_url"]
        author = issue.get("user", {}).get("login")
        created_at = _parse_dt(issue.get("created_at", ""))
        updated_at = _parse_dt(issue.get("updated_at", ""))

        comments = await self._fetch_comments(repo_name, issue_number)
        content_md = _build_markdown(title, body, comments)

        return NormalizedDocument(
            doc_id=f"github_issue_{issue_id}",
            source="github",
            source_url=html_url,
            title=title,
            content_markdown=content_md,
            author=author,
            created_at=created_at,
            updated_at=updated_at,
        )

    @retry(stop=stop_after_attempt(3), wait=wait_exponential(multiplier=1, min=1, max=10))
    async def _fetch_comments(self, repo_name: str, issue_number: int) -> list[dict]:
        resp = await self._client.get(
            f"/repos/{repo_name}/issues/{issue_number}/comments",
            params={"per_page": 100},
        )
        resp.raise_for_status()
        return resp.json()


def _build_markdown(title: str, body: str, comments: list[dict]) -> str:
    parts = [f"# {title}", "", body]
    for comment in comments:
        author = comment.get("user", {}).get("login", "unknown")
        parts.append(f"\n---\n**{author}:**\n{comment['body']}")
    return "\n".join(parts)


def _parse_dt(iso: str) -> datetime:
    if not iso:
        return datetime.now(timezone.utc).replace(tzinfo=None)
    dt = datetime.fromisoformat(iso.replace("Z", "+00:00"))
    return dt.astimezone(timezone.utc).replace(tzinfo=None)
```

- [ ] **Step 7: 테스트 통과 확인**

```bash
pytest ingestion/tests/unit/test_notion_fetcher.py ingestion/tests/unit/test_github_fetcher.py -v
```

Expected: 4개 테스트 모두 PASSED

- [ ] **Step 8: 커밋**

```bash
git add ingestion/fetchers/ ingestion/tests/unit/test_notion_fetcher.py ingestion/tests/unit/test_github_fetcher.py
git commit -m "feat: fetchers — Notion/GitHub 구현 (형제 병렬 fetch + tenacity)"
```

---

### Task 7: embedder.py (TDD)

**Files:**
- Create: `ingestion/tests/unit/test_embedder.py`
- Create: `ingestion/embedder.py`

- [ ] **Step 1: 실패 테스트 작성**

```python
# ingestion/tests/unit/test_embedder.py
from unittest.mock import AsyncMock, patch

import pytest

from embedder import EMBED_BATCH_SIZE, embed
from schemas import ChunkData, EmbeddedChunk


def _make_chunks(n: int, doc_id: str = "doc1") -> list[ChunkData]:
    return [ChunkData(id=f"id{i}", doc_id=doc_id, chunk_index=i, text=f"chunk {i}") for i in range(n)]


@pytest.mark.unit
async def test_embed_returns_embedded_chunks():
    chunks = _make_chunks(3)
    mock_vector = [0.1] * 1536

    with patch("embedder._embed_batch", new_callable=AsyncMock) as mock_batch:
        mock_batch.return_value = [
            EmbeddedChunk(id=c.id, doc_id=c.doc_id, chunk_index=c.chunk_index, text=c.text, vector=mock_vector)
            for c in chunks
        ]
        result = await embed(chunks)

    assert len(result) == 3
    assert all(isinstance(r, EmbeddedChunk) for r in result)
    assert all(len(r.vector) == 1536 for r in result)


@pytest.mark.unit
async def test_embed_splits_into_batches():
    n = EMBED_BATCH_SIZE + 5
    chunks = _make_chunks(n)
    call_count = 0

    async def fake_batch(batch: list[ChunkData]) -> list[EmbeddedChunk]:
        nonlocal call_count
        call_count += 1
        return [
            EmbeddedChunk(id=c.id, doc_id=c.doc_id, chunk_index=c.chunk_index, text=c.text, vector=[0.0] * 1536)
            for c in batch
        ]

    with patch("embedder._embed_batch", side_effect=fake_batch):
        result = await embed(chunks)

    assert call_count == 2  # 두 배치로 분할
    assert len(result) == n


@pytest.mark.unit
async def test_embed_preserves_order():
    chunks = _make_chunks(EMBED_BATCH_SIZE + 10)

    async def fake_batch(batch: list[ChunkData]) -> list[EmbeddedChunk]:
        return [
            EmbeddedChunk(id=c.id, doc_id=c.doc_id, chunk_index=c.chunk_index, text=c.text, vector=[float(c.chunk_index)] * 1536)
            for c in batch
        ]

    with patch("embedder._embed_batch", side_effect=fake_batch):
        result = await embed(chunks)

    assert [r.chunk_index for r in result] == list(range(len(chunks)))
```

- [ ] **Step 2: 테스트 실패 확인**

```bash
pytest ingestion/tests/unit/test_embedder.py -v
```

Expected: `ModuleNotFoundError: No module named 'embedder'`

- [ ] **Step 3: embedder.py 구현**

```python
# ingestion/embedder.py
from __future__ import annotations

import asyncio

from openai import AsyncOpenAI
from tenacity import retry, stop_after_attempt, wait_exponential

from config import settings
from schemas import ChunkData, EmbeddedChunk

EMBED_BATCH_SIZE = settings.embed_batch_size

_client = AsyncOpenAI(api_key=settings.openai_api_key)


async def embed(chunks: list[ChunkData]) -> list[EmbeddedChunk]:
    if not chunks:
        return []
    batches = [chunks[i : i + EMBED_BATCH_SIZE] for i in range(0, len(chunks), EMBED_BATCH_SIZE)]
    results = await asyncio.gather(*[_embed_batch(b) for b in batches])
    return [chunk for batch_result in results for chunk in batch_result]


@retry(stop=stop_after_attempt(3), wait=wait_exponential(multiplier=1, min=1, max=10))
async def _embed_batch(chunks: list[ChunkData]) -> list[EmbeddedChunk]:
    texts = [c.text for c in chunks]
    response = await _client.embeddings.create(
        model=settings.openai_embedding_model, input=texts
    )
    return [
        EmbeddedChunk(
            id=chunk.id,
            doc_id=chunk.doc_id,
            chunk_index=chunk.chunk_index,
            text=chunk.text,
            vector=data.embedding,
        )
        for chunk, data in zip(chunks, response.data)
    ]
```

- [ ] **Step 4: 테스트 통과 확인**

```bash
pytest ingestion/tests/unit/test_embedder.py -v
```

Expected: 3개 테스트 모두 PASSED

- [ ] **Step 5: 커밋**

```bash
git add ingestion/embedder.py ingestion/tests/unit/test_embedder.py
git commit -m "feat: embedder.py — 배치 분할 병렬 임베딩"
```

---

### Task 8: tagger.py (TDD)

**Files:**
- Create: `ingestion/tests/unit/test_tagger.py`
- Create: `ingestion/tagger.py`

- [ ] **Step 1: 실패 테스트 작성**

```python
# ingestion/tests/unit/test_tagger.py
import json
from datetime import datetime
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from schemas import NormalizedDocument, TagResult
from tagger import tag


def _make_doc(content: str = "content", title: str = "Title") -> NormalizedDocument:
    return NormalizedDocument(
        doc_id="doc1",
        source="notion",
        source_url="http://x",
        title=title,
        content_markdown=content,
        author=None,
        created_at=datetime(2024, 1, 1),
        updated_at=datetime(2024, 1, 1),
    )


def _mock_claude_response(json_str: str) -> MagicMock:
    mock_content = MagicMock()
    mock_content.text = json_str
    mock_response = MagicMock()
    mock_response.content = [mock_content]
    return mock_response


@pytest.mark.unit
async def test_tag_returns_tag_result():
    valid_json = json.dumps({"tags": ["python", "async", "redis"], "category": "backend"})
    mock_client = AsyncMock()
    mock_client.messages.create = AsyncMock(return_value=_mock_claude_response(valid_json))

    with patch("tagger._client", mock_client):
        result = await tag(_make_doc())

    assert isinstance(result, TagResult)
    assert "python" in result.tags
    assert result.category == "backend"


@pytest.mark.unit
async def test_tag_invalid_json_returns_fallback():
    mock_client = AsyncMock()
    mock_client.messages.create = AsyncMock(
        return_value=_mock_claude_response("not valid json")
    )

    with patch("tagger._client", mock_client):
        result = await tag(_make_doc())

    assert result == TagResult(tags=[], category=None)


@pytest.mark.unit
async def test_tag_truncates_long_content():
    long_content = "word " * 10000
    doc = _make_doc(content=long_content)

    captured_prompt: list[str] = []

    async def capture_create(**kwargs):
        for msg in kwargs.get("messages", []):
            captured_prompt.append(msg.get("content", ""))
        return _mock_claude_response(json.dumps({"tags": [], "category": None}))

    mock_client = AsyncMock()
    mock_client.messages.create = capture_create

    with patch("tagger._client", mock_client):
        await tag(doc)

    assert captured_prompt
    sent_content = captured_prompt[0]
    # 2000토큰 한계로 실제 전송된 내용이 원본보다 훨씬 짧아야 함
    assert len(sent_content) < len(long_content)
```

- [ ] **Step 2: 테스트 실패 확인**

```bash
pytest ingestion/tests/unit/test_tagger.py -v
```

Expected: `ModuleNotFoundError: No module named 'tagger'`

- [ ] **Step 3: tagger.py 구현**

```python
# ingestion/tagger.py
from __future__ import annotations

import json
import logging

import tiktoken
from anthropic import AsyncAnthropic
from tenacity import retry, stop_after_attempt, wait_exponential

from config import settings
from schemas import NormalizedDocument, TagResult

logger = logging.getLogger(__name__)

_client = AsyncAnthropic(api_key=settings.anthropic_api_key)
_enc = tiktoken.get_encoding("cl100k_base")

_SYSTEM_PROMPT = (
    "You are a technical content tagger. "
    "Given a document title and content, extract up to 5 keywords and one category. "
    'Respond ONLY with valid JSON: {"tags": ["kw1", ...], "category": "cat_or_null"}'
)


async def tag(doc: NormalizedDocument) -> TagResult:
    tokens = _enc.encode(doc.content_markdown)
    truncated = _enc.decode(tokens[: settings.tagger_max_tokens])
    prompt = f"Title: {doc.title}\n\n{truncated}"
    return await _call_claude(prompt)


@retry(stop=stop_after_attempt(3), wait=wait_exponential(multiplier=1, min=1, max=10))
async def _call_claude(prompt: str) -> TagResult:
    response = await _client.messages.create(
        model=settings.anthropic_model,
        max_tokens=256,
        system=_SYSTEM_PROMPT,
        messages=[{"role": "user", "content": prompt}],
    )
    raw = response.content[0].text
    try:
        data = json.loads(raw)
        return TagResult(
            tags=data.get("tags", [])[:5],
            category=data.get("category") or None,
        )
    except (json.JSONDecodeError, KeyError):
        logger.warning("Tagger JSON parse failed, returning empty TagResult. raw=%r", raw)
        return TagResult(tags=[], category=None)
```

- [ ] **Step 4: 테스트 통과 확인**

```bash
pytest ingestion/tests/unit/test_tagger.py -v
```

Expected: 3개 테스트 모두 PASSED

- [ ] **Step 5: 커밋**

```bash
git add ingestion/tagger.py ingestion/tests/unit/test_tagger.py
git commit -m "feat: tagger.py — Claude API + 2000토큰 truncation"
```

---

### Task 9: store.py (TDD)

**Files:**
- Create: `ingestion/store.py`
- Create: `ingestion/tests/unit/test_store.py`

- [ ] **Step 1: store 단위 테스트 작성 (mock DB)**

```python
# ingestion/tests/unit/test_store.py
from datetime import datetime
from unittest.mock import AsyncMock, MagicMock, call, patch

import pytest

from schemas import EmbeddedChunk, NormalizedDocument, TagResult
from store import upsert


def _make_doc() -> NormalizedDocument:
    return NormalizedDocument(
        doc_id="notion_abc",
        source="notion",
        source_url="http://x",
        title="T",
        content_markdown="hello world",
        author="user1",
        created_at=datetime(2024, 1, 1),
        updated_at=datetime(2024, 1, 2),
    )


def _make_chunks(n: int = 2) -> list[EmbeddedChunk]:
    return [
        EmbeddedChunk(id=f"c{i}", doc_id="notion_abc", chunk_index=i, text=f"t{i}", vector=[0.1] * 1536)
        for i in range(n)
    ]


@pytest.mark.unit
async def test_upsert_executes_within_transaction():
    db = AsyncMock()
    ctx = AsyncMock()
    ctx.__aenter__ = AsyncMock(return_value=ctx)
    ctx.__aexit__ = AsyncMock(return_value=False)
    db.begin = MagicMock(return_value=ctx)
    db.execute = AsyncMock()

    doc = _make_doc()
    chunks = _make_chunks(2)
    tags = TagResult(tags=["x"], category="cat")

    await upsert(doc, chunks, tags, db)

    db.begin.assert_called_once()
    assert db.execute.call_count >= 2  # DELETE + INSERT


@pytest.mark.unit
async def test_upsert_with_empty_chunks():
    db = AsyncMock()
    ctx = AsyncMock()
    ctx.__aenter__ = AsyncMock(return_value=ctx)
    ctx.__aexit__ = AsyncMock(return_value=False)
    db.begin = MagicMock(return_value=ctx)
    db.execute = AsyncMock()

    await upsert(_make_doc(), [], TagResult(tags=[], category=None), db)

    # DELETE + Document UPSERT (청크 INSERT는 없어도 됨)
    assert db.execute.call_count >= 1
```

- [ ] **Step 2: 테스트 실패 확인**

```bash
pytest ingestion/tests/unit/test_store.py -v
```

Expected: `ModuleNotFoundError: No module named 'store'`

- [ ] **Step 3: store.py 구현**

```python
# ingestion/store.py
from __future__ import annotations

import hashlib
from datetime import datetime

from sqlalchemy import delete, insert
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from models import Chunk, Document
from schemas import EmbeddedChunk, NormalizedDocument, TagResult


async def upsert(
    doc: NormalizedDocument,
    chunks: list[EmbeddedChunk],
    tags: TagResult,
    db: AsyncSession,
) -> None:
    content_hash = hashlib.sha256(doc.content_markdown.encode()).hexdigest()

    async with db.begin():
        # 1. 기존 청크 삭제
        await db.execute(delete(Chunk).where(Chunk.doc_id == doc.doc_id))

        # 2. Document UPSERT
        stmt = (
            pg_insert(Document)
            .values(
                doc_id=doc.doc_id,
                source=doc.source,
                source_url=doc.source_url,
                title=doc.title,
                author=doc.author,
                tags=tags.tags,
                category=tags.category,
                content_hash=content_hash,
                content_markdown=doc.content_markdown,
                status="active",
                created_at=doc.created_at,
                updated_at=doc.updated_at,
                indexed_at=datetime.utcnow(),
                chunk_count=len(chunks),
                metadata_=doc.extra_metadata,
            )
            .on_conflict_do_update(
                index_elements=["doc_id"],
                set_={
                    "title": doc.title,
                    "author": doc.author,
                    "tags": tags.tags,
                    "category": tags.category,
                    "content_hash": content_hash,
                    "content_markdown": doc.content_markdown,
                    "updated_at": doc.updated_at,
                    "indexed_at": datetime.utcnow(),
                    "chunk_count": len(chunks),
                    "metadata_": doc.extra_metadata,
                },
            )
        )
        await db.execute(stmt)

        # 3. 청크 bulk INSERT
        if chunks:
            await db.execute(
                insert(Chunk),
                [
                    {
                        "id": c.id,
                        "doc_id": c.doc_id,
                        "chunk_index": c.chunk_index,
                        "text": c.text,
                        "heading_context": None,
                        "embedding": c.vector,
                        "token_count": None,
                    }
                    for c in chunks
                ],
            )
```

- [ ] **Step 4: 테스트 통과 확인**

```bash
pytest ingestion/tests/unit/test_store.py -v
```

Expected: 2개 테스트 모두 PASSED

- [ ] **Step 5: 커밋**

```bash
git add ingestion/store.py ingestion/tests/unit/test_store.py
git commit -m "feat: store.py — bulk INSERT + 단일 트랜잭션"
```

---

### Task 10: pipeline.py (TDD)

**Files:**
- Create: `ingestion/tests/unit/test_pipeline.py`
- Create: `ingestion/pipeline.py`

- [ ] **Step 1: 실패 테스트 작성**

```python
# ingestion/tests/unit/test_pipeline.py
import hashlib
from datetime import datetime
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from pipeline import Pipeline, PipelineResult
from schemas import ChunkData, EmbeddedChunk, NormalizedDocument, TagResult


def _make_doc(content: str = "hello world") -> NormalizedDocument:
    return NormalizedDocument(
        doc_id="notion_abc",
        source="notion",
        source_url="http://x",
        title="T",
        content_markdown=content,
        author=None,
        created_at=datetime(2024, 1, 1),
        updated_at=datetime(2024, 1, 1),
    )


def _make_pipeline(
    existing_hash: str | None = None,
    fetch_doc: NormalizedDocument | None = None,
) -> tuple[Pipeline, MagicMock, AsyncMock]:
    mock_fetcher = AsyncMock()
    doc = fetch_doc or _make_doc()
    mock_fetcher.fetch = AsyncMock(return_value=doc)

    mock_chunk_fn = MagicMock(
        return_value=[ChunkData(id="c1", doc_id=doc.doc_id, chunk_index=0, text="t")]
    )
    mock_embed_fn = AsyncMock(
        return_value=[EmbeddedChunk(id="c1", doc_id=doc.doc_id, chunk_index=0, text="t", vector=[0.1] * 1536)]
    )
    mock_tag_fn = AsyncMock(return_value=TagResult(tags=["x"], category="cat"))
    mock_store_fn = AsyncMock()

    mock_db = AsyncMock()
    mock_db.scalar = AsyncMock(return_value=existing_hash)
    mock_db_log_begin = AsyncMock()
    mock_db_log_begin.__aenter__ = AsyncMock(return_value=mock_db_log_begin)
    mock_db_log_begin.__aexit__ = AsyncMock(return_value=False)
    mock_db.begin = MagicMock(return_value=mock_db_log_begin)
    mock_db.add = MagicMock()
    mock_db.commit = AsyncMock()

    mock_session_factory = MagicMock()
    mock_session_ctx = AsyncMock()
    mock_session_ctx.__aenter__ = AsyncMock(return_value=mock_db)
    mock_session_ctx.__aexit__ = AsyncMock(return_value=False)
    mock_session_factory.return_value = mock_session_ctx

    pipeline = Pipeline(
        chunk_fn=mock_chunk_fn,
        embed_fn=mock_embed_fn,
        tag_fn=mock_tag_fn,
        store_fn=mock_store_fn,
        session_factory=mock_session_factory,
    )
    return pipeline, mock_fetcher, mock_store_fn


@pytest.mark.unit
async def test_pipeline_processes_new_doc():
    pipeline, fetcher, store_fn = _make_pipeline(existing_hash=None)
    event = {"source": "notion", "doc_id": "notion_abc"}

    result = await pipeline.run(fetcher, event)

    assert result.status == "processed"
    assert result.chunk_count == 1
    store_fn.assert_called_once()


@pytest.mark.unit
async def test_pipeline_skips_unchanged_doc():
    doc = _make_doc()
    existing_hash = hashlib.sha256(doc.content_markdown.encode()).hexdigest()
    pipeline, fetcher, store_fn = _make_pipeline(existing_hash=existing_hash, fetch_doc=doc)
    event = {"source": "notion", "doc_id": "notion_abc"}

    result = await pipeline.run(fetcher, event)

    assert result.status == "skipped"
    store_fn.assert_not_called()


@pytest.mark.unit
async def test_pipeline_error_returns_error_status():
    pipeline, fetcher, _ = _make_pipeline()
    fetcher.fetch = AsyncMock(side_effect=RuntimeError("fetch failed"))
    event = {"source": "notion", "doc_id": "notion_abc"}

    result = await pipeline.run(fetcher, event)

    assert result.status == "error"
    assert "fetch failed" in result.error


@pytest.mark.unit
async def test_pipeline_embed_and_tag_called_in_parallel():
    """embed_fn과 tag_fn이 asyncio.gather로 동시에 호출되는지 확인"""
    import asyncio

    call_log: list[str] = []

    async def slow_embed(chunks):
        call_log.append("embed_start")
        await asyncio.sleep(0.01)
        call_log.append("embed_end")
        return [EmbeddedChunk(id="c1", doc_id="notion_abc", chunk_index=0, text="t", vector=[0.1] * 1536)]

    async def slow_tag(doc):
        call_log.append("tag_start")
        await asyncio.sleep(0.01)
        call_log.append("tag_end")
        return TagResult(tags=[], category=None)

    pipeline, fetcher, _ = _make_pipeline()
    pipeline._embed_fn = slow_embed
    pipeline._tag_fn = slow_tag

    event = {"source": "notion", "doc_id": "notion_abc"}
    # 직접 internal 속성 교체 (테스트 목적)
    from unittest.mock import patch

    with patch.object(pipeline, "_embed_fn", slow_embed), patch.object(pipeline, "_tag_fn", slow_tag):
        await pipeline.run(fetcher, event)

    # 병렬이면 embed_start와 tag_start가 embed_end/tag_end 전에 모두 나타남
    assert call_log.index("embed_start") < call_log.index("embed_end")
    assert call_log.index("tag_start") < call_log.index("tag_end")
```

- [ ] **Step 2: 테스트 실패 확인**

```bash
pytest ingestion/tests/unit/test_pipeline.py -v
```

Expected: `ModuleNotFoundError: No module named 'pipeline'`

- [ ] **Step 3: pipeline.py 구현**

```python
# ingestion/pipeline.py
from __future__ import annotations

import asyncio
import hashlib
import logging
import time
from dataclasses import dataclass
from typing import Literal, Protocol

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from models import Document, IngestionLog
from schemas import ChunkData, EmbeddedChunk, NormalizedDocument, TagResult

logger = logging.getLogger(__name__)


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
        session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        self._chunk_fn = chunk_fn
        self._embed_fn = embed_fn
        self._tag_fn = tag_fn
        self._store_fn = store_fn
        self._session_factory = session_factory

    async def run(self, fetcher, event: dict) -> PipelineResult:
        started_at = time.monotonic()
        doc_id = event.get("doc_id", "unknown")
        result: PipelineResult | None = None
        error_msg: str | None = None

        async with self._session_factory() as db:
            try:
                doc = await fetcher.fetch(event)
                doc_id = doc.doc_id

                existing_hash: str | None = await db.scalar(
                    select(Document.content_hash).where(Document.doc_id == doc.doc_id)
                )

                if existing_hash is not None:
                    new_hash = hashlib.sha256(doc.content_markdown.encode()).hexdigest()
                    if existing_hash == new_hash:
                        result = PipelineResult(doc_id=doc_id, status="skipped")
                        return result

                chunks = self._chunk_fn(doc)

                embedded_chunks, tags = await asyncio.gather(
                    self._embed_fn(chunks),
                    self._tag_fn(doc),
                )

                await self._store_fn(doc, embedded_chunks, tags, db)

                result = PipelineResult(
                    doc_id=doc_id,
                    status="processed",
                    chunk_count=len(embedded_chunks),
                )

            except Exception as exc:
                error_msg = str(exc)
                logger.exception("Pipeline error for doc_id=%s", doc_id)
                result = PipelineResult(doc_id=doc_id, status="error", error=error_msg)

            finally:
                elapsed_ms = int((time.monotonic() - started_at) * 1000)
                async with db.begin():
                    db.add(
                        IngestionLog(
                            doc_id=doc_id,
                            event_type=event.get("event_type", "unknown"),
                            source_event=event,
                            processing_ms=elapsed_ms,
                            status="error" if error_msg else "success",
                            error=error_msg,
                        )
                    )

        return result
```

- [ ] **Step 4: 테스트 통과 확인**

```bash
pytest ingestion/tests/unit/test_pipeline.py -v
```

Expected: 4개 테스트 모두 PASSED

- [ ] **Step 5: 커밋**

```bash
git add ingestion/pipeline.py ingestion/tests/unit/test_pipeline.py
git commit -m "feat: pipeline.py — embed/tag 병렬 + sessionmaker + IngestionLog finally"
```

---

### Task 11: worker.py (TDD)

**Files:**
- Create: `ingestion/tests/unit/test_worker.py`
- Create: `ingestion/worker.py`

- [ ] **Step 1: 실패 테스트 작성**

```python
# ingestion/tests/unit/test_worker.py
import json
from unittest.mock import AsyncMock, MagicMock

import pytest

from worker import Worker


def _make_worker(pipeline=None, redis=None, http_client=None):
    mock_pipeline = pipeline or AsyncMock()
    mock_pipeline.run = AsyncMock(return_value=MagicMock(status="processed"))
    mock_redis = redis or AsyncMock()
    mock_http_client = http_client or MagicMock()
    return Worker(redis=mock_redis, pipeline=mock_pipeline, http_client=mock_http_client)


def _make_msg(source: str, doc_id_key: str, doc_id_val: str) -> tuple[bytes, dict]:
    if source == "notion":
        payload = {"data": {"id": doc_id_val}}
    else:
        payload = {"issue": {"id": int(doc_id_val)}, "repository": {"full_name": "org/repo"}}

    event = {
        "source": source,
        "event_type": "page.updated" if source == "notion" else "issues.opened",
        "payload": payload,
    }
    msg_id = b"123-0"
    fields = {b"data": json.dumps(event).encode()}
    return msg_id, fields


@pytest.mark.unit
async def test_worker_skips_debounced_doc():
    mock_redis = AsyncMock()
    mock_redis.set = AsyncMock(return_value=None)  # None = key already existed
    mock_redis.xack = AsyncMock()
    mock_pipeline = AsyncMock()

    worker = _make_worker(pipeline=mock_pipeline, redis=mock_redis)
    msg_id, fields = _make_msg("notion", "id", "abc123")

    await worker.process(msg_id, fields, consumer_group="ingestion_group")

    mock_pipeline.run.assert_not_called()
    mock_redis.xack.assert_called_once()


@pytest.mark.unit
async def test_worker_processes_new_event():
    mock_redis = AsyncMock()
    mock_redis.set = AsyncMock(return_value=True)  # True = key newly set
    mock_pipeline = AsyncMock()
    mock_pipeline.run = AsyncMock(return_value=MagicMock(status="processed"))

    worker = _make_worker(pipeline=mock_pipeline, redis=mock_redis)
    msg_id, fields = _make_msg("notion", "id", "abc123")

    await worker.process(msg_id, fields, consumer_group="ingestion_group")

    mock_pipeline.run.assert_called_once()


@pytest.mark.unit
async def test_worker_selects_notion_fetcher():
    from fetchers.notion import NotionFetcher

    mock_redis = AsyncMock()
    mock_redis.set = AsyncMock(return_value=True)
    mock_pipeline = AsyncMock()
    mock_pipeline.run = AsyncMock(return_value=MagicMock(status="processed"))

    worker = _make_worker(pipeline=mock_pipeline, redis=mock_redis)
    msg_id, fields = _make_msg("notion", "id", "abc123")

    await worker.process(msg_id, fields, consumer_group="ingestion_group")

    _, call_kwargs = mock_pipeline.run.call_args
    fetcher_arg = mock_pipeline.run.call_args[0][0]
    assert isinstance(fetcher_arg, NotionFetcher)


@pytest.mark.unit
async def test_worker_selects_github_fetcher():
    from fetchers.github import GitHubFetcher

    mock_redis = AsyncMock()
    mock_redis.set = AsyncMock(return_value=True)
    mock_pipeline = AsyncMock()
    mock_pipeline.run = AsyncMock(return_value=MagicMock(status="processed"))

    worker = _make_worker(pipeline=mock_pipeline, redis=mock_redis)
    msg_id, fields = _make_msg("github", "issue_id", "456")

    await worker.process(msg_id, fields, consumer_group="ingestion_group")

    fetcher_arg = mock_pipeline.run.call_args[0][0]
    assert isinstance(fetcher_arg, GitHubFetcher)
```

- [ ] **Step 2: 테스트 실패 확인**

```bash
pytest ingestion/tests/unit/test_worker.py -v
```

Expected: `ModuleNotFoundError: No module named 'worker'`

- [ ] **Step 3: worker.py 구현**

```python
# ingestion/worker.py
from __future__ import annotations

import json
import logging

import httpx
from redis.asyncio import Redis

from config import settings
from fetchers.github import GitHubFetcher
from fetchers.notion import NotionFetcher
from pipeline import Pipeline

logger = logging.getLogger(__name__)

DEBOUNCE_TTL = 300  # 5분
STREAM_NAME = "knowledge_hub_events"


class Worker:
    def __init__(
        self,
        redis: Redis,
        pipeline: Pipeline,
        http_client: httpx.AsyncClient,
    ) -> None:
        self._redis = redis
        self._pipeline = pipeline
        self._http_client = http_client

    async def process(
        self,
        msg_id: bytes,
        fields: dict,
        consumer_group: str,
    ) -> None:
        event = json.loads(fields[b"data"])
        source = event["source"]

        doc_id = _extract_doc_id(source, event)
        event["doc_id"] = doc_id

        # Debounce: SET NX EX — 원자적
        key = f"debounce:{doc_id}"
        acquired = await self._redis.set(key, 1, ex=DEBOUNCE_TTL, nx=True)

        if acquired is None:
            logger.info("Debounce skip: doc_id=%s", doc_id)
            await self._redis.xack(STREAM_NAME, consumer_group, msg_id)
            return

        fetcher = _select_fetcher(source, self._http_client)
        result = await self._pipeline.run(fetcher, event)
        logger.info("Pipeline result: doc_id=%s status=%s", result.doc_id, result.status)


def _extract_doc_id(source: str, event: dict) -> str:
    payload = event["payload"]
    if source == "notion":
        return f"notion_{payload['data']['id']}"
    if source == "github":
        return f"github_issue_{payload['issue']['id']}"
    raise ValueError(f"Unknown source: {source!r}")


def _select_fetcher(source: str, client: httpx.AsyncClient):
    if source == "notion":
        return NotionFetcher(client)
    if source == "github":
        return GitHubFetcher(client)
    raise ValueError(f"Unknown source: {source!r}")
```

- [ ] **Step 4: 테스트 통과 확인**

```bash
pytest ingestion/tests/unit/test_worker.py -v
```

Expected: 4개 테스트 모두 PASSED

- [ ] **Step 5: 커밋**

```bash
git add ingestion/worker.py ingestion/tests/unit/test_worker.py
git commit -m "feat: worker.py — Debounce SET NX EX + Fetcher 선택"
```

---

### Task 12: main.py

**Files:**
- Create: `ingestion/main.py`

- [ ] **Step 1: main.py 작성**

```python
# ingestion/main.py
from __future__ import annotations

import asyncio
import json
import logging
import signal
import time

import httpx
from redis.asyncio import Redis
from redis.exceptions import ResponseError

import chunker
import embedder
import store
import tagger
from config import settings
from database import async_session_factory
from pipeline import Pipeline
from worker import STREAM_NAME, Worker

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO)

CONSUMER_GROUP = "ingestion_group"
DLQ_STREAM = "knowledge_hub_events_dlq"
MAX_RETRIES = 3


async def _ensure_consumer_group(redis: Redis) -> None:
    try:
        await redis.xgroup_create(STREAM_NAME, CONSUMER_GROUP, "$", mkstream=True)
        logger.info("Consumer group created: %s", CONSUMER_GROUP)
    except ResponseError as e:
        if "BUSYGROUP" not in str(e):
            raise


async def _move_dlq(redis: Redis) -> None:
    pending = await redis.xpending_range(
        STREAM_NAME, CONSUMER_GROUP, min="-", max="+", count=100
    )
    for entry in pending:
        if entry["times_delivered"] >= MAX_RETRIES:
            msgs = await redis.xrange(
                STREAM_NAME,
                min=entry["message_id"],
                max=entry["message_id"],
            )
            if msgs:
                _, fields = msgs[0]
                await redis.xadd(DLQ_STREAM, {**fields, b"failed_at": str(time.time()).encode()})
                await redis.xack(STREAM_NAME, CONSUMER_GROUP, entry["message_id"])
                logger.warning("Moved to DLQ: msg_id=%s", entry["message_id"])


async def polling_loop(redis: Redis, worker: Worker, stop_event: asyncio.Event) -> None:
    sem = asyncio.Semaphore(settings.process_concurrency)

    async def process_with_sem(msg_id: bytes, fields: dict) -> None:
        async with sem:
            try:
                await worker.process(msg_id, fields, CONSUMER_GROUP)
                await redis.xack(STREAM_NAME, CONSUMER_GROUP, msg_id)
            except Exception:
                logger.exception("Worker error for msg_id=%s", msg_id)

    while not stop_event.is_set():
        await _move_dlq(redis)

        messages = await redis.xreadgroup(
            CONSUMER_GROUP,
            settings.consumer_name,
            {STREAM_NAME: ">"},
            count=10,
            block=5000,
        )
        if not messages:
            continue

        _, batch = messages[0]
        await asyncio.gather(*[process_with_sem(msg_id, fields) for msg_id, fields in batch])


async def main() -> None:
    stop_event = asyncio.Event()

    def _handle_signal(*_):
        logger.info("Shutdown signal received")
        stop_event.set()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, _handle_signal)

    redis = Redis.from_url(settings.redis_url, decode_responses=False)
    await _ensure_consumer_group(redis)

    async with httpx.AsyncClient(timeout=30.0) as http_client:
        pipeline = Pipeline(
            chunk_fn=chunker.chunk,
            embed_fn=embedder.embed,
            tag_fn=tagger.tag,
            store_fn=store.upsert,
            session_factory=async_session_factory,
        )
        worker = Worker(redis=redis, pipeline=pipeline, http_client=http_client)
        logger.info("Ingestion worker started: consumer=%s", settings.consumer_name)
        await polling_loop(redis, worker, stop_event)

    await redis.aclose()
    logger.info("Ingestion worker stopped")


if __name__ == "__main__":
    asyncio.run(main())
```

- [ ] **Step 2: import 확인**

```bash
cd ingestion && python -c "import main; print('OK')"
```

Expected: `OK` (실제 실행은 안 됨)

- [ ] **Step 3: 커밋**

```bash
git add ingestion/main.py
git commit -m "feat: main.py — 폴링 루프 + DLQ + httpx lifecycle"
```

---

### Task 13: 통합 테스트

**Files:**
- Modify: `ingestion/tests/integration/test_store_integration.py`
- Create: `ingestion/tests/integration/test_pipeline_integration.py`
- Create: `ingestion/tests/integration/test_debounce_integration.py`

- [ ] **Step 1: store 통합 테스트 작성**

```python
# ingestion/tests/integration/test_store_integration.py
import asyncio
from datetime import datetime

import pytest
import pytest_asyncio
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from models import Base, Chunk, Document
from schemas import EmbeddedChunk, NormalizedDocument, TagResult
from store import upsert


@pytest.fixture(scope="module")
def event_loop():
    loop = asyncio.new_event_loop()
    yield loop
    loop.close()


@pytest.fixture(scope="module")
async def db_engine(postgresql):
    """testcontainers PostgreSQL fixture."""
    db_url = f"postgresql+asyncpg://{postgresql.get_connection_url().replace('postgresql://', '')}"
    engine = create_async_engine(db_url)
    async with engine.begin() as conn:
        await conn.execute(sa_text("CREATE EXTENSION IF NOT EXISTS vector"))
        await conn.run_sync(Base.metadata.create_all)
    yield engine
    await engine.dispose()


@pytest.fixture
async def session(db_engine) -> AsyncSession:
    factory = async_sessionmaker(db_engine, class_=AsyncSession, expire_on_commit=False)
    async with factory() as sess:
        yield sess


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
        EmbeddedChunk(id=f"chunk_{i}", doc_id="notion_test1", chunk_index=i, text=f"text {i}", vector=[0.1] * 1536)
        for i in range(n)
    ]


@pytest.mark.integration
async def test_upsert_inserts_document_and_chunks(session):
    doc = _make_doc()
    chunks = _make_chunks(3)
    tags = TagResult(tags=["python", "test"], category="backend")

    await upsert(doc, chunks, tags, session)

    stored_doc = await session.get(Document, "notion_test1")
    assert stored_doc is not None
    assert stored_doc.title == "Integration Test"
    assert stored_doc.tags == ["python", "test"]
    assert stored_doc.chunk_count == 3

    from sqlalchemy import select
    result = await session.execute(select(Chunk).where(Chunk.doc_id == "notion_test1"))
    stored_chunks = result.scalars().all()
    assert len(stored_chunks) == 3


@pytest.mark.integration
async def test_upsert_replaces_existing_chunks(session):
    doc = _make_doc()
    await upsert(doc, _make_chunks(3), TagResult(tags=[], category=None), session)
    # 새 청크로 교체
    new_chunks = _make_chunks(2)
    await upsert(_make_doc(content="updated content"), new_chunks, TagResult(tags=[], category=None), session)

    from sqlalchemy import select
    result = await session.execute(select(Chunk).where(Chunk.doc_id == "notion_test1"))
    stored_chunks = result.scalars().all()
    assert len(stored_chunks) == 2
```

- [ ] **Step 2: debounce 통합 테스트 작성**

```python
# ingestion/tests/integration/test_debounce_integration.py
import asyncio

import pytest
from redis.asyncio import Redis

DEBOUNCE_KEY = "debounce:test_doc_integration"
DEBOUNCE_TTL = 2  # 테스트용 짧은 TTL


@pytest.fixture
async def redis_client(redis_container):
    client = Redis.from_url(redis_container.get_connection_url())
    yield client
    await client.delete(DEBOUNCE_KEY)
    await client.aclose()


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
    await redis_client.set(DEBOUNCE_KEY, 1, ex=1, nx=True)  # 1초 TTL
    await asyncio.sleep(1.1)
    result = await redis_client.set(DEBOUNCE_KEY, 1, ex=1, nx=True)
    assert result is True  # 만료 후 다시 설정 가능
```

- [ ] **Step 3: 통합 테스트 실행 (testcontainers 필요)**

```bash
pip install -e ".[test]"
docker ps  # Docker 실행 확인
pytest ingestion/tests/integration/ -v -m integration
```

Expected: 통합 테스트 모두 PASSED

- [ ] **Step 4: 전체 단위 테스트 실행**

```bash
pytest ingestion/tests/unit/ -v -m unit
```

Expected: 전체 단위 테스트 PASSED, 커버리지 80% 이상

- [ ] **Step 5: 최종 커밋**

```bash
git add ingestion/tests/integration/
git commit -m "test: Ingestion 통합 테스트 추가"
```

---

## 구현 완료 체크리스트

- [ ] `pyproject.toml` 의존성 추가 완료
- [ ] `schemas.py` — NormalizedDocument, ChunkData, EmbeddedChunk, TagResult
- [ ] `config.py` — pydantic-settings v2, consumer_name, embed_batch_size
- [ ] `models.py` — Document, Chunk(ORM), IngestionLog
- [ ] `database.py` — async_session_factory
- [ ] `alembic/` — 초기 마이그레이션 (pgvector, HNSW, FTS 포함)
- [ ] `chunker.py` — 헤딩 분할, tiktoken, overlap, min-token 병합
- [ ] `fetchers/notion.py` — 형제 블록 병렬 fetch, tenacity retry
- [ ] `fetchers/github.py` — 댓글 fetch, tenacity retry
- [ ] `embedder.py` — 배치 분할, 배치 병렬 처리
- [ ] `tagger.py` — 2000토큰 truncation, JSON fallback
- [ ] `store.py` — bulk INSERT, 단일 트랜잭션
- [ ] `pipeline.py` — asyncio.gather embed+tag, IngestionLog finally
- [ ] `worker.py` — SET NX EX debounce, 소스별 fetcher 선택
- [ ] `main.py` — XGROUP CREATE MKSTREAM, DLQ 이동, 세마포어 병렬 처리
- [ ] 단위 테스트 80%+ 커버리지
- [ ] 통합 테스트 (store, debounce)
