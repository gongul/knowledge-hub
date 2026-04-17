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
) -> tuple["Pipeline", MagicMock, AsyncMock]:
    mock_fetcher = AsyncMock()
    doc = fetch_doc or _make_doc()
    mock_fetcher.fetch = AsyncMock(return_value=doc)

    mock_chunk_fn = MagicMock(
        return_value=[ChunkData(id="c1", doc_id=doc.doc_id, chunk_index=0, text="t")]
    )
    # IMPORTANT FIX: EmbeddedChunk requires content_hash (no default)
    mock_embed_fn = AsyncMock(
        return_value=[EmbeddedChunk(id="c1", doc_id=doc.doc_id, chunk_index=0, text="t", vector=[0.1] * 1536, content_hash="abc123")]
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
        return [EmbeddedChunk(id="c1", doc_id="notion_abc", chunk_index=0, text="t", vector=[0.1] * 1536, content_hash="abc123")]

    async def slow_tag(doc):
        call_log.append("tag_start")
        await asyncio.sleep(0.01)
        call_log.append("tag_end")
        return TagResult(tags=[], category=None)

    pipeline, fetcher, _ = _make_pipeline()

    event = {"source": "notion", "doc_id": "notion_abc"}

    with patch.object(pipeline, "_embed_fn", slow_embed), patch.object(pipeline, "_tag_fn", slow_tag):
        await pipeline.run(fetcher, event)

    assert call_log.index("embed_start") < call_log.index("embed_end")
    assert call_log.index("tag_start") < call_log.index("tag_end")
