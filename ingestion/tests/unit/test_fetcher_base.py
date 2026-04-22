# ingestion/tests/unit/test_fetcher_base.py
"""Unit tests for BaseFetcher ABC abstract methods (QUAL-05)."""
from __future__ import annotations

import pytest

from fetchers.base import BaseFetcher
from fetchers.github import GitHubFetcher
from fetchers.notion import NotionFetcher


def test_base_fetcher_requires_get_doc_id():
    """Test that BaseFetcher cannot be instantiated without get_doc_id implementation."""
    from fetchers.base import BaseFetcher

    # TypeError: Can't instantiate abstract class BaseFetcher with abstract method get_doc_id
    with pytest.raises(TypeError, match="abstract"):
        # Create a minimal subclass that only implements fetch
        class IncompleteFetcher(BaseFetcher):
            async def fetch(self, event_payload: dict):
                from schemas import NormalizedDocument
                return NormalizedDocument(
                    doc_id="test",
                    source="test",
                    source_url="https://example.com",
                    title="Test",
                    content_markdown="Test content",
                )

        import httpx

        client = httpx.AsyncClient()
        IncompleteFetcher(client)


def test_base_fetcher_requires_validate_event():
    """Test that BaseFetcher cannot be instantiated without validate_event implementation."""
    from fetchers.base import BaseFetcher

    # TypeError: Can't instantiate abstract class BaseFetcher with abstract method validate_event
    with pytest.raises(TypeError, match="abstract"):
        # Create a minimal subclass that only implements fetch
        class IncompleteFetcher(BaseFetcher):
            async def fetch(self, event_payload: dict):
                from schemas import NormalizedDocument
                return NormalizedDocument(
                    doc_id="test",
                    source="test",
                    source_url="https://example.com",
                    title="Test",
                    content_markdown="Test content",
                )

        import httpx

        client = httpx.AsyncClient()
        IncompleteFetcher(client)


def test_notion_fetcher_implements_all_abstract_methods():
    """Test that NotionFetcher implements all required abstract methods."""
    import httpx

    client = httpx.AsyncClient()
    fetcher = NotionFetcher(client)

    # Verify the methods exist and are callable
    assert hasattr(fetcher, "get_doc_id")
    assert callable(fetcher.get_doc_id)
    assert hasattr(fetcher, "validate_event")
    assert callable(fetcher.validate_event)
    assert hasattr(fetcher, "fetch")
    assert callable(fetcher.fetch)


def test_github_fetcher_implements_all_abstract_methods():
    """Test that GitHubFetcher implements all required abstract methods."""
    import httpx

    client = httpx.AsyncClient()
    fetcher = GitHubFetcher(client)

    # Verify the methods exist and are callable
    assert hasattr(fetcher, "get_doc_id")
    assert callable(fetcher.get_doc_id)
    assert hasattr(fetcher, "validate_event")
    assert callable(fetcher.validate_event)
    assert hasattr(fetcher, "fetch")
    assert callable(fetcher.fetch)


def test_notion_validate_event_returns_bool():
    """Test that NotionFetcher.validate_event returns bool for valid/invalid events."""
    import httpx

    client = httpx.AsyncClient()
    fetcher = NotionFetcher(client)

    # Valid event
    valid_event = {
        "payload": {
            "data": {"id": "page-123"},
            "url": "https://notion.so/page-123",
        }
    }
    assert fetcher.validate_event(valid_event) is True

    # Invalid event (missing data.id)
    invalid_event = {"payload": {}}
    assert fetcher.validate_event(invalid_event) is False

    # Invalid event (missing payload)
    invalid_event2 = {}
    assert fetcher.validate_event(invalid_event2) is False


def test_github_validate_event_rejects_empty():
    """Test that GitHubFetcher.validate_event rejects empty or malformed events."""
    import httpx

    client = httpx.AsyncClient()
    fetcher = GitHubFetcher(client)

    # Valid event
    valid_event = {
        "payload": {
            "issue": {"id": 12345, "number": 1},
            "repository": {"full_name": "owner/repo"},
        }
    }
    assert fetcher.validate_event(valid_event) is True

    # Invalid event (missing issue)
    invalid_event = {"payload": {}}
    assert fetcher.validate_event(invalid_event) is False

    # Invalid event (empty payload)
    invalid_event2 = {}
    assert fetcher.validate_event(invalid_event2) is False
