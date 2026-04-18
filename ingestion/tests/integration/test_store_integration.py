# ingestion/tests/integration/test_store_integration.py
from datetime import datetime

import pytest
import pytest_asyncio
from sqlalchemy import select
from sqlalchemy import text as sa_text  # CQ-01: must import
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from models import Base, Chunk, Document
from schemas import EmbeddedChunk, NormalizedDocument, TagResult
from store import upsert


@pytest_asyncio.fixture
async def session(postgresql):
    """
    Create a fresh engine + schema per test.
    store.upsert calls db.begin() internally, so we yield a bare session
    without any pre-started transaction.
    """
    conn_url = postgresql.get_connection_url()
    # testcontainers returns postgresql+psycopg2://...; swap driver for asyncpg
    db_url = conn_url.replace("postgresql+psycopg2://", "postgresql+asyncpg://", 1).replace(
        "postgresql://", "postgresql+asyncpg://", 1
    )
    engine = create_async_engine(db_url)
    try:
        async with engine.begin() as conn:
            await conn.execute(sa_text("CREATE EXTENSION IF NOT EXISTS vector"))
            await conn.run_sync(Base.metadata.create_all)

        factory = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
        async with factory() as sess:
            yield sess

        # Teardown: remove all rows for test isolation
        async with factory() as cleanup:
            async with cleanup.begin():
                await cleanup.execute(sa_text("DELETE FROM chunks"))
                await cleanup.execute(sa_text("DELETE FROM documents"))
    finally:
        await engine.dispose()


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
        EmbeddedChunk(
            id=f"chunk_{i}",
            doc_id="notion_test1",
            chunk_index=i,
            text=f"text {i}",
            vector=[0.1] * 1536,
            content_hash=f"hash{i}",  # required field
        )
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

    result = await session.execute(select(Chunk).where(Chunk.doc_id == "notion_test1"))
    stored_chunks = result.scalars().all()
    assert len(stored_chunks) == 3


@pytest.mark.integration
async def test_upsert_replaces_existing_chunks(session):
    doc = _make_doc()
    await upsert(doc, _make_chunks(3), TagResult(tags=[], category=None), session)
    new_chunks = _make_chunks(2)
    await upsert(
        _make_doc(content="updated content"),
        new_chunks,
        TagResult(tags=[], category=None),
        session,
    )

    result = await session.execute(select(Chunk).where(Chunk.doc_id == "notion_test1"))
    stored_chunks = result.scalars().all()
    assert len(stored_chunks) == 2
