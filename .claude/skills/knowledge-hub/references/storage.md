# Storage Reference

## 데이터베이스 구성

단일 PostgreSQL에 pgvector 확장을 더해 메타데이터와 벡터를 함께 관리한다. 별도 Vector DB 없이 시작하여 인프라 복잡도를 최소화한다.

## SQLAlchemy 모델

```python
# ingestion/models.py

import os
from datetime import datetime
from sqlalchemy import (
    Column, String, Text, DateTime, Integer, Float,
    JSON, ARRAY, Index, text as sa_text,
)
from sqlalchemy.orm import DeclarativeBase
from pgvector.sqlalchemy import Vector

EMBEDDING_DIMENSION = int(os.getenv("EMBEDDING_DIMENSION", "1536"))

class Base(DeclarativeBase):
    pass


class Document(Base):
    """정규화된 문서 메타데이터"""
    __tablename__ = "documents"

    doc_id = Column(String, primary_key=True)              # "notion_abc123"
    source = Column(String, nullable=False)                 # "notion" | "github"
    source_url = Column(Text, nullable=False)               # 원본 링크
    title = Column(Text, nullable=False)
    author = Column(String, nullable=True)
    tags = Column(ARRAY(String), default=[])
    category = Column(String, nullable=True)
    content_hash = Column(String(64), nullable=False)       # SHA-256
    content_markdown = Column(Text, nullable=False)         # 원본 Markdown
    status = Column(String, default="active")               # active | archived | deleted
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
    """임베딩된 문서 청크"""
    __tablename__ = "chunks"

    id = Column(String, primary_key=True)                   # UUID
    doc_id = Column(String, nullable=False, index=True)     # FK → documents
    chunk_index = Column(Integer, nullable=False)
    text = Column(Text, nullable=False)
    heading_context = Column(String, nullable=True)         # "연체 > 이자 계산"
    embedding = Column(Vector(EMBEDDING_DIMENSION))
    token_count = Column(Integer, nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow)

    __table_args__ = (
        # HNSW 인덱스는 Alembic 마이그레이션에서 raw SQL로 생성
        # (SQLAlchemy가 직접 지원하지 않음)
        Index("idx_chunks_doc_id", "doc_id"),
    )


class IngestionLog(Base):
    """수집 처리 이력"""
    __tablename__ = "ingestion_logs"

    id = Column(Integer, primary_key=True, autoincrement=True)
    doc_id = Column(String, nullable=True)
    event_type = Column(String, nullable=False)             # "created" | "updated" | "deleted"
    source_event = Column(JSON, nullable=False)             # Webhook payload 원본
    processing_ms = Column(Integer, nullable=True)
    status = Column(String, default="success")              # success | error
    error = Column(Text, nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow)
```

> `query/models.py`는 ingestion의 모델과 동일한 테이블 구조를 갖되, `QueryLog` 테이블이 추가되고 `IngestionLog`는 제외한다. `query/models.py`에서도 `EMBEDDING_DIMENSION = int(os.getenv("EMBEDDING_DIMENSION", "1536"))`을 동일하게 읽는다.

```python
# query/models.py의 QueryLog (ingestion에는 없음)

class QueryLog(Base):
    """질의 처리 이력 — 검색 품질 개선의 핵심 데이터"""
    __tablename__ = "query_logs"

    id = Column(Integer, primary_key=True, autoincrement=True)
    query_text = Column(Text, nullable=False)
    retrieved_doc_ids = Column(ARRAY(String), default=[])
    retrieved_scores = Column(ARRAY(Float), default=[])     # 각 문서의 유사도 점수
    answer_text = Column(Text, nullable=True)
    confidence = Column(Float, nullable=True)
    feedback = Column(String, nullable=True)                # "helpful" | "not_helpful"
    latency_ms = Column(Integer, nullable=True)
    model_used = Column(String, nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow)
```

## 데이터베이스 세션 관리

```python
# ingestion/database.py (query/database.py도 동일)

import os
from contextlib import asynccontextmanager
from sqlalchemy.ext.asyncio import (
    create_async_engine, async_sessionmaker, AsyncSession
)

DATABASE_URL = os.environ["DATABASE_URL"]

engine = create_async_engine(
    DATABASE_URL,
    echo=False,
    pool_size=10,
    max_overflow=20,
)

async_session_factory = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)


@asynccontextmanager
async def get_session():
    async with async_session_factory() as session:
        async with session.begin():
            yield session
```

> 각 서비스(`webhook/`, `ingestion/`, `query/`)는 독립적인 `database.py`를 가지며, 공유된 DB 세션이 없다. 모든 서비스가 같은 PostgreSQL DB를 가리키지만 각 서비스가 자체 연결풀을 관리한다.

## Alembic 설정

### 초기화

```bash
alembic init alembic
```

### alembic/env.py 수정 사항

```python
# alembic/env.py

import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'ingestion'))

from models import Base       # ingestion/models.py (원본)
from database import engine   # ingestion/database.py

target_metadata = Base.metadata

# run_migrations_online()에서 async 엔진 사용
```

> Alembic은 repo root에서 실행되며, ingestion 서비스의 모델을 source of truth로 사용한다. query/models.py는 동일한 테이블 구조를 유지하되 독립적인 스냅샷이다.

### 초기 마이그레이션 (pgvector 포함)

```python
# alembic/versions/001_initial.py

def upgrade():
    # pgvector 확장 활성화
    op.execute("CREATE EXTENSION IF NOT EXISTS vector")
    
    # 테이블 생성은 SQLAlchemy 모델 기반 autogenerate
    # ...
    
    # HNSW 벡터 인덱스 (autogenerate가 지원하지 않으므로 수동)
    op.execute("""
        CREATE INDEX idx_chunks_embedding_hnsw 
        ON chunks 
        USING hnsw (embedding vector_cosine_ops)
        WITH (m = 16, ef_construction = 200)
    """)
    
    # Full-Text Search용 tsvector 컬럼 + 인덱스
    op.execute("""
        ALTER TABLE chunks ADD COLUMN text_tsv TSVECTOR
        GENERATED ALWAYS AS (to_tsvector('simple', text)) STORED
    """)
    op.execute("""
        CREATE INDEX idx_chunks_fts ON chunks USING GIN(text_tsv)
    """)


def downgrade():
    op.execute("DROP INDEX IF EXISTS idx_chunks_fts")
    op.execute("DROP INDEX IF EXISTS idx_chunks_embedding_hnsw")
    # ...
    op.execute("DROP EXTENSION IF EXISTS vector")
```

## 데이터 조작 패턴

### 문서 Upsert (업데이트 시 기존 청크 교체)

```python
async def upsert_document(
    doc: NormalizedDocument,
    chunks: list[Chunk],
    session: AsyncSession,
):
    """
    문서를 저장하고 청크를 교체한다.
    기존 청크를 모두 삭제한 뒤 새 청크를 삽입하는 방식이다.
    부분 업데이트는 복잡도가 높고 버그 가능성이 크므로 전체 교체가 안전하다.
    """
    import hashlib
    
    content_hash = hashlib.sha256(doc.content_markdown.encode()).hexdigest()
    
    # 기존 문서 확인
    existing = await session.get(Document, doc.doc_id)
    
    if existing and existing.content_hash == content_hash:
        # 내용 변경 없음 → 스킵
        return False
    
    # 기존 청크 삭제
    if existing:
        await session.execute(
            sa_text("DELETE FROM chunks WHERE doc_id = :doc_id"),
            {"doc_id": doc.doc_id}
        )
    
    # 문서 메타데이터 upsert
    document = Document(
        doc_id=doc.doc_id,
        source=doc.source,
        source_url=doc.source_url,
        title=doc.title,
        author=doc.author,
        tags=doc.tags,
        content_hash=content_hash,
        content_markdown=doc.content_markdown,
        created_at=doc.created_at,
        updated_at=doc.updated_at,
        indexed_at=datetime.utcnow(),
        chunk_count=len(chunks),
        metadata_=doc.metadata,
    )
    await session.merge(document)
    
    # 새 청크 삽입
    for chunk in chunks:
        session.add(chunk)
    
    await session.flush()
    return True
```

### Soft Delete

```python
async def soft_delete_document(doc_id: str, session: AsyncSession):
    """
    문서를 소프트 삭제한다.
    - status를 'deleted'로 변경
    - 벡터 인덱스에서 제외 (검색 쿼리에서 status='active' 필터)
    - 청크 벡터는 유지 (90일 후 배치 삭제)
    
    하드 삭제하지 않는 이유:
    Notion 페이지가 삭제 후 복원되면 처음부터 재처리해야 한다.
    소프트 삭제는 복원 시 status만 'active'로 돌리면 된다.
    """
    doc = await session.get(Document, doc_id)
    if doc:
        doc.status = "deleted"
        doc.updated_at = datetime.utcnow()
```

### 오래된 삭제 문서 정리 (배치)

```python
from datetime import datetime, timedelta

async def cleanup_deleted_documents(days: int = 90):
    """90일 이상 된 deleted 문서와 청크를 영구 삭제"""
    cutoff = datetime.utcnow() - timedelta(days=days)
    
    async with get_session() as session:
        # 청크 먼저 삭제
        await session.execute(sa_text("""
            DELETE FROM chunks 
            WHERE doc_id IN (
                SELECT doc_id FROM documents 
                WHERE status = 'deleted' AND updated_at < :cutoff
            )
        """), {"cutoff": cutoff})
        
        # 문서 삭제
        await session.execute(sa_text("""
            DELETE FROM documents 
            WHERE status = 'deleted' AND updated_at < :cutoff
        """), {"cutoff": cutoff})
```

## 인덱스 전략 요약

| 인덱스 | 대상 | 용도 |
|--------|------|------|
| HNSW (vector_cosine_ops) | chunks.embedding | 벡터 ANN 검색 |
| GIN (tsvector) | chunks.text_tsv | 키워드 Full-Text Search |
| GIN (array) | documents.tags | 태그 필터링 |
| B-tree | documents.source, status, updated_at | 메타데이터 필터 |
| B-tree | chunks.doc_id | JOIN 성능 |

## pgvector → Qdrant 전환 가이드

전환 시점: 벡터 검색 p99 지연 > 100ms 또는 총 청크 수 > 50만

전환 범위:
- Chunk 모델에서 embedding 컬럼 제거
- retriever.py의 _vector_search를 Qdrant 클라이언트로 교체
- embedder.py의 저장 로직을 Qdrant upsert로 교체
- 메타데이터 DB(PostgreSQL)는 그대로 유지

영향 없는 부분:
- 정규화, 청킹, 프롬프트, LLM 합성 — 벡터 DB와 무관
- 키워드 검색 — PostgreSQL FTS 그대로

## docker-compose.yml (다중 서비스 구조)

```yaml
version: "3.9"

services:
  postgres:
    image: pgvector/pgvector:pg16
    environment:
      POSTGRES_DB: knowledge_hub
      POSTGRES_USER: khub
      POSTGRES_PASSWORD: khub_local
    ports:
      - "5432:5432"
    volumes:
      - pgdata:/var/lib/postgresql/data
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U khub"]
      interval: 5s
      timeout: 3s
      retries: 5

  redis:
    image: redis:7-alpine
    ports:
      - "6379:6379"
    healthcheck:
      test: ["CMD", "redis-cli", "ping"]
      interval: 5s
      timeout: 3s
      retries: 5

  webhook:
    build:
      context: webhook/
      dockerfile: Dockerfile
    ports:
      - "8001:8001"
    env_file: .env
    depends_on:
      redis:
        condition: service_healthy

  ingestion:
    build:
      context: ingestion/
      dockerfile: Dockerfile
    env_file: .env
    depends_on:
      postgres:
        condition: service_healthy
      redis:
        condition: service_healthy

  query:
    build:
      context: query/
      dockerfile: Dockerfile
    ports:
      - "8002:8002"
    env_file: .env
    depends_on:
      postgres:
        condition: service_healthy

volumes:
  pgdata:
```

> 각 서비스(`webhook/`, `ingestion/`, `query/`)는 자신의 `Dockerfile`을 가지며, `context: <service>/`로 빌드할 때 해당 서비스의 파일만 복사된다. webhook은 Redis만 필요하고, ingestion은 PostgreSQL과 Redis 모두 필요하며, query는 PostgreSQL만 필요하다.

## .env.example

```bash
# Database
DATABASE_URL=postgresql+asyncpg://khub:khub_local@localhost:5432/knowledge_hub
REDIS_URL=redis://localhost:6379

# Notion
NOTION_API_KEY=ntn_...
NOTION_WEBHOOK_SECRET=whsec_...

# GitHub
GITHUB_WEBHOOK_SECRET=ghwhsec_...
GITHUB_TOKEN=ghp_...          # GitHub API 호출용 (이슈/댓글 fetch)

# OpenAI (임베딩)
OPENAI_API_KEY=sk-...
EMBEDDING_MODEL=text-embedding-3-small
EMBEDDING_DIMENSION=1536

# Anthropic (LLM)
ANTHROPIC_API_KEY=sk-ant-...
LLM_MODEL=claude-sonnet-4-20250514

# Chunking
CHUNK_MAX_TOKENS=1000
CHUNK_OVERLAP_RATIO=0.2

# Search
SEARCH_TOP_K=20
RERANK_TOP_K=5
SIMILARITY_THRESHOLD=0.7
```
