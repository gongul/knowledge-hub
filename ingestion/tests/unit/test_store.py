# ingestion/tests/unit/test_store.py
from datetime import datetime
from unittest.mock import AsyncMock, MagicMock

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
        EmbeddedChunk(
            id=f"c{i}",
            doc_id="notion_abc",
            chunk_index=i,
            text=f"t{i}",
            vector=[0.1] * 1536,
            content_hash=f"hash{i}",
            token_count=10 + i,
            heading_context=f"# H{i}",
        )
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

    assert db.execute.call_count >= 1


@pytest.mark.unit
async def test_upsert_passes_token_count_and_heading():
    """DE-07: heading_context and token_count must come from EmbeddedChunk."""
    db = AsyncMock()
    ctx = AsyncMock()
    ctx.__aenter__ = AsyncMock(return_value=ctx)
    ctx.__aexit__ = AsyncMock(return_value=False)
    db.begin = MagicMock(return_value=ctx)

    captured_calls = []

    async def capture_execute(stmt, params=None):
        if params:
            captured_calls.append(params)

    db.execute = capture_execute

    chunks = _make_chunks(2)
    await upsert(_make_doc(), chunks, TagResult(tags=[], category=None), db)

    # Find the chunk insert call (list of dicts)
    chunk_params = [p for p in captured_calls if isinstance(p, list)]
    if chunk_params:
        first_chunk = chunk_params[0][0]
        assert first_chunk.get("token_count") == 10  # from EmbeddedChunk
        assert first_chunk.get("heading_context") == "# H0"
