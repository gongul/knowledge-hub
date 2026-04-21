# ingestion/tests/unit/test_constants.py
"""Tests for ingestion/constants.py magic numbers."""

import pytest

# This import will fail initially (RED phase)
from ingestion.constants import (
    CONSUMER_GROUP,
    DB_STATEMENT_TIMEOUT_MS,
    DEFAULT_EMBED_BATCH_SIZE,
    DEFAULT_HTTP_TIMEOUT,
    DEFAULT_MAX_TOKENS,
    DEFAULT_OVERLAP_RATIO,
    DEBOUNCE_TTL_SECONDS,
    DLQ_STREAM,
    EMBEDDING_DIMENSION,
    GITHUB_MAX_CONCURRENT,
    HASH_CACHE_MAX_SIZE,
    HASH_CACHE_TTL_SECONDS,
    MAX_DOCUMENT_SIZE_BYTES,
    MIN_CHUNK_TOKENS,
    NOTION_MAX_CONCURRENT,
    STREAM_NAME,
)


class TestStreamConstants:
    """Test Redis Stream constants."""

    def test_stream_name_defined(self) -> None:
        """STREAM_NAME should be 'knowledge_hub_events'."""
        assert STREAM_NAME == "knowledge_hub_events"

    def test_consumer_group_defined(self) -> None:
        """CONSUMER_GROUP should be 'ingestion_group'."""
        assert CONSUMER_GROUP == "ingestion_group"

    def test_dlq_stream_defined(self) -> None:
        """DLQ_STREAM should be 'knowledge_hub_events_dlq'."""
        assert DLQ_STREAM == "knowledge_hub_events_dlq"


class TestDebounceConstants:
    """Test debounce-related constants."""

    def test_debounce_ttl_is_positive_int(self) -> None:
        """DEBOUNCE_TTL_SECONDS should be a positive integer (300 = 5 minutes)."""
        assert isinstance(DEBOUNCE_TTL_SECONDS, int)
        assert DEBOUNCE_TTL_SECONDS > 0
        assert DEBOUNCE_TTL_SECONDS == 300


class TestChunkingConstants:
    """Test text chunking constants."""

    def test_min_chunk_tokens_defined(self) -> None:
        """MIN_CHUNK_TOKENS should be 100."""
        assert MIN_CHUNK_TOKENS == 100

    def test_default_max_tokens_defined(self) -> None:
        """DEFAULT_MAX_TOKENS should be 1000."""
        assert DEFAULT_MAX_TOKENS == 1000

    def test_default_overlap_ratio_defined(self) -> None:
        """DEFAULT_OVERLAP_RATIO should be 0.2 (20%)."""
        assert DEFAULT_OVERLAP_RATIO == 0.2


class TestEmbeddingConstants:
    """Test embedding-related constants."""

    def test_embedding_dimension_is_1536(self) -> None:
        """EMBEDDING_DIMENSION should be 1536 (OpenAI text-embedding-3-small)."""
        assert EMBEDDING_DIMENSION == 1536

    def test_default_embed_batch_size_defined(self) -> None:
        """DEFAULT_EMBED_BATCH_SIZE should be 100."""
        assert DEFAULT_EMBED_BATCH_SIZE == 100


class TestConcurrencyConstants:
    """Test concurrency limits for external APIs."""

    def test_notion_max_concurrent_defined(self) -> None:
        """NOTION_MAX_CONCURRENT should be 3 (rate limit)."""
        assert NOTION_MAX_CONCURRENT == 3

    def test_github_max_concurrent_defined(self) -> None:
        """GITHUB_MAX_CONCURRENT should be 10."""
        assert GITHUB_MAX_CONCURRENT == 10


class TestTimeoutConstants:
    """Test timeout-related constants."""

    def test_default_http_timeout_defined(self) -> None:
        """DEFAULT_HTTP_TIMEOUT should be 30.0 seconds."""
        assert DEFAULT_HTTP_TIMEOUT == 30.0

    def test_db_statement_timeout_defined(self) -> None:
        """DB_STATEMENT_TIMEOUT_MS should be 30000 (30 seconds)."""
        assert DB_STATEMENT_TIMEOUT_MS == 30000


class TestCacheConstants:
    """Test cache-related constants."""

    def test_hash_cache_max_size_defined(self) -> None:
        """HASH_CACHE_MAX_SIZE should be 10000."""
        assert HASH_CACHE_MAX_SIZE == 10_000

    def test_hash_cache_ttl_defined(self) -> None:
        """HASH_CACHE_TTL_SECONDS should be 300 (5 minutes)."""
        assert HASH_CACHE_TTL_SECONDS == 300


class TestSizeConstants:
    """Test size limits."""

    def test_max_document_size_bytes(self) -> None:
        """MAX_DOCUMENT_SIZE_BYTES should be 50MB."""
        assert MAX_DOCUMENT_SIZE_BYTES == 50 * 1024 * 1024
