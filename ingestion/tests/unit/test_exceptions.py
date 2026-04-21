"""Unit tests for custom exception hierarchy."""

import pytest

from ingestion.exceptions import (
    ChunkingError,
    EmbeddingError,
    FetchError,
    IngestionError,
    StorageError,
    TaggingError,
    ValidationError,
)


class TestIngestionError:
    """Test base IngestionError class."""

    def test_ingestion_error_is_exception(self):
        """Test that IngestionError inherits from Exception."""
        exc = IngestionError("test error")
        assert isinstance(exc, Exception)


class TestFetchError:
    """Test FetchError exception."""

    def test_fetch_error_is_ingestion_error(self):
        """Test that FetchError inherits from IngestionError."""
        exc = FetchError("fetch failed")
        assert isinstance(exc, IngestionError)

    def test_fetch_error_carries_message(self):
        """Test that FetchError carries error message."""
        msg = "Failed to fetch document"
        exc = FetchError(msg)
        assert str(exc) == msg

    def test_fetch_error_with_doc_id(self):
        """Test that FetchError carries doc_id attribute."""
        doc_id = "doc-123"
        exc = FetchError("fetch failed", doc_id=doc_id)
        assert exc.doc_id == doc_id

    def test_fetch_error_without_doc_id(self):
        """Test that FetchError defaults doc_id to None."""
        exc = FetchError("fetch failed")
        assert exc.doc_id is None


class TestChunkingError:
    """Test ChunkingError exception."""

    def test_chunking_error_is_ingestion_error(self):
        """Test that ChunkingError inherits from IngestionError."""
        exc = ChunkingError("chunking failed")
        assert isinstance(exc, IngestionError)


class TestEmbeddingError:
    """Test EmbeddingError exception."""

    def test_embedding_error_is_ingestion_error(self):
        """Test that EmbeddingError inherits from IngestionError."""
        exc = EmbeddingError("embedding failed")
        assert isinstance(exc, IngestionError)


class TestTaggingError:
    """Test TaggingError exception."""

    def test_tagging_error_is_ingestion_error(self):
        """Test that TaggingError inherits from IngestionError."""
        exc = TaggingError("tagging failed")
        assert isinstance(exc, IngestionError)


class TestStorageError:
    """Test StorageError exception."""

    def test_storage_error_is_ingestion_error(self):
        """Test that StorageError inherits from IngestionError."""
        exc = StorageError("storage failed")
        assert isinstance(exc, IngestionError)


class TestValidationError:
    """Test ValidationError exception."""

    def test_validation_error_is_ingestion_error(self):
        """Test that ValidationError inherits from IngestionError."""
        exc = ValidationError("validation failed")
        assert isinstance(exc, IngestionError)
