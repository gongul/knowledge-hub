# ingestion/fetchers/base.py
from abc import ABC, abstractmethod

import httpx

from schemas import NormalizedDocument


class BaseFetcher(ABC):
    """Abstract base class for fetching documents from external sources.

    Subclasses must implement:
    - fetch(): Fetch and normalize document content
    - get_doc_id(): Extract unique document ID from event payload
    - validate_event(): Validate event payload structure
    """

    def __init__(self, client: httpx.AsyncClient) -> None:
        self._client = client

    @abstractmethod
    async def fetch(self, event_payload: dict) -> NormalizedDocument:
        """Fetch and normalize document content from source.

        Args:
            event_payload: Raw event payload from webhook

        Returns:
            NormalizedDocument with fetched content
        """
        ...

    @abstractmethod
    def get_doc_id(self, event_payload: dict) -> str:
        """Extract unique document ID from event payload.

        The doc_id format must be consistent with the format used in
        worker._extract_doc_id() for debounce key generation.

        Args:
            event_payload: Raw event payload from webhook

        Returns:
            Unique document ID with source prefix (e.g., "notion_abc-123")

        Raises:
            ValueError: If required fields are missing from payload
        """
        ...

    @abstractmethod
    def validate_event(self, event_payload: dict) -> bool:
        """Validate event payload structure before processing.

        Args:
            event_payload: Raw event payload from webhook

        Returns:
            True if event is valid and should be processed, False otherwise

        Notes:
            Should return False for:
            - Missing required fields (payload, data.id, issue.id, etc.)
            - Malformed event structures
            - Events that should be skipped (e.g., property-only changes)
        """
        ...
