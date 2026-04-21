"""Custom exception hierarchy for ingestion service.

This module defines a hierarchy of exceptions for consistent error handling
throughout the ingestion service. All exceptions inherit from IngestionError,
allowing for granular exception handling while maintaining a common base.
"""


class IngestionError(Exception):
    """Base exception for all ingestion-related errors.

    All custom exceptions in the ingestion service should inherit from this
    base class to enable consistent error handling and logging.
    """

    pass


class FetchError(IngestionError):
    """Exception raised when fetching a document fails.

    Attributes:
        doc_id: Optional document ID that failed to fetch.
    """

    def __init__(self, message: str, doc_id: str | None = None) -> None:
        """Initialize FetchError.

        Args:
            message: Error message describing what went wrong.
            doc_id: Optional document ID that failed to fetch.
        """
        super().__init__(message)
        self.doc_id = doc_id


class ChunkingError(IngestionError):
    """Exception raised when chunking a document fails."""

    pass


class EmbeddingError(IngestionError):
    """Exception raised when generating embeddings fails."""

    pass


class TaggingError(IngestionError):
    """Exception raised when tagging a document fails."""

    pass


class StorageError(IngestionError):
    """Exception raised when storing data to the database fails."""

    pass


class ValidationError(IngestionError):
    """Exception raised when input validation fails."""

    pass
