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
