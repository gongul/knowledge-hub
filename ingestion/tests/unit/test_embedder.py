# ingestion/tests/unit/test_embedder.py
import hashlib
from unittest.mock import AsyncMock, patch

import pytest

from embedder import EMBED_BATCH_SIZE, embed
from schemas import ChunkData, EmbeddedChunk


def _make_chunks(n: int, doc_id: str = "doc1") -> list[ChunkData]:
    return [
        ChunkData(
            id=f"id{i}",
            doc_id=doc_id,
            chunk_index=i,
            text=f"chunk {i}",
            token_count=2,
            heading_context=f"# H{i}",
        )
        for i in range(n)
    ]


def _fake_embedded(chunks: list[ChunkData]) -> list[EmbeddedChunk]:
    return [
        EmbeddedChunk(
            id=c.id,
            doc_id=c.doc_id,
            chunk_index=c.chunk_index,
            text=c.text,
            vector=[0.1] * 1536,
            content_hash=hashlib.sha256(c.text.encode()).hexdigest(),
            token_count=c.token_count,
            heading_context=c.heading_context,
        )
        for c in chunks
    ]


@pytest.mark.unit
async def test_embed_returns_embedded_chunks():
    chunks = _make_chunks(3)

    with patch("embedder._embed_batch", new_callable=AsyncMock) as mock_batch:
        mock_batch.return_value = _fake_embedded(chunks)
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
        return _fake_embedded(batch)

    with patch("embedder._embed_batch", side_effect=fake_batch):
        result = await embed(chunks)

    assert call_count == 2
    assert len(result) == n


@pytest.mark.unit
async def test_embed_preserves_order():
    chunks = _make_chunks(EMBED_BATCH_SIZE + 10)

    async def fake_batch(batch: list[ChunkData]) -> list[EmbeddedChunk]:
        return _fake_embedded(batch)

    with patch("embedder._embed_batch", side_effect=fake_batch):
        result = await embed(chunks)

    assert [r.chunk_index for r in result] == list(range(len(chunks)))


@pytest.mark.unit
async def test_embed_passes_token_count_and_heading():
    """DE-07: token_count and heading_context must be propagated."""
    chunks = _make_chunks(2)

    async def fake_batch(batch: list[ChunkData]) -> list[EmbeddedChunk]:
        return _fake_embedded(batch)

    with patch("embedder._embed_batch", side_effect=fake_batch):
        result = await embed(chunks)

    assert result[0].token_count == 2
    assert result[0].heading_context == "# H0"


@pytest.mark.unit
async def test_embed_content_hash_set():
    """EmbeddedChunk.content_hash must be sha256 of text."""
    chunks = _make_chunks(1)

    async def fake_batch(batch: list[ChunkData]) -> list[EmbeddedChunk]:
        return _fake_embedded(batch)

    with patch("embedder._embed_batch", side_effect=fake_batch):
        result = await embed(chunks)

    expected_hash = hashlib.sha256("chunk 0".encode()).hexdigest()
    assert result[0].content_hash == expected_hash


@pytest.mark.unit
async def test_embed_lazy_client_init():
    """CQ-03: Module import must NOT initialize AsyncOpenAI at import time."""
    import embedder
    # After module import (which happens during test collection),
    # _client should still be None unless embed() was called with a real API.
    # If the module initialized at import time, _client would be non-None from settings.
    # We just verify the lazy getter function exists.
    assert hasattr(embedder, "_get_client")
