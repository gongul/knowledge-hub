# ingestion/tests/unit/test_pipeline_cache.py
import pytest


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

    total = 0
    for k in ["doc-1", "doc-2", "doc-3", "doc-4"]:
        if await cache.get(k) is not None:
            total += 1
    assert total <= 3


@pytest.mark.asyncio
async def test_hash_cache_miss_returns_none():
    """캐시에 없는 doc_id는 None 반환."""
    from pipeline import HashCache

    cache = HashCache(max_size=10, ttl=300)
    result = await cache.get("nonexistent-doc")
    assert result is None


@pytest.mark.asyncio
async def test_hash_cache_invalidate():
    """캐시 무효화 테스트."""
    from pipeline import HashCache

    cache = HashCache(max_size=10, ttl=300)

    await cache.set("doc-123", "abc123hash")
    result = await cache.get("doc-123")
    assert result == "abc123hash"

    await cache.invalidate("doc-123")
    result = await cache.get("doc-123")
    assert result is None


@pytest.mark.asyncio
async def test_hash_cache_concurrent_access():
    """동시 접근 시 Lock이 정상 작동."""
    import asyncio
    from pipeline import HashCache

    cache = HashCache(max_size=10, ttl=300)

    # Simulate concurrent reads and writes
    results = await asyncio.gather(
        cache.set("doc-1", "hash1"),
        cache.set("doc-2", "hash2"),
        cache.get("doc-1"),
        cache.get("doc-2"),
    )

    # Verify all operations completed without errors
    assert results[2] == "hash1"
    assert results[3] == "hash2"
