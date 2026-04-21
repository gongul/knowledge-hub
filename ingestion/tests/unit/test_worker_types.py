"""Type annotation tests for worker.py functions.

Tests that function signatures properly accept WebhookEvent and other types.
"""
import pytest
from schemas import WebhookEvent
from worker import _extract_doc_id


@pytest.mark.unit
def test_extract_doc_id_notion_uses_typed_event():
    """Verify _extract_doc_id signature accepts WebhookEvent for Notion."""
    event = WebhookEvent(
        source="notion",
        payload={"data": {"id": "abc123-def456"}},
        event_type="page.updated"
    )

    result = _extract_doc_id("notion", event)

    assert result == "notion_abc123-def456"


@pytest.mark.unit
def test_extract_doc_id_notion_returns_notion_prefix():
    """Verify _extract_doc_id returns correct doc_id format for Notion."""
    event = WebhookEvent(
        source="notion",
        payload={"data": {"id": "page-uuid-123"}},
        event_type="page.updated"
    )

    result = _extract_doc_id("notion", event)

    assert result.startswith("notion_")
    assert result == "notion_page-uuid-123"


@pytest.mark.unit
def test_extract_doc_id_github_returns_github_prefix():
    """Verify _extract_doc_id returns correct doc_id format for GitHub."""
    event = WebhookEvent(
        source="github",
        payload={"issue": {"id": 98765}, "repository": {"full_name": "org/repo"}},
        event_type="issues.opened"
    )

    result = _extract_doc_id("github", event)

    assert result.startswith("github_issue_")
    assert result == "github_issue_98765"


@pytest.mark.unit
def test_extract_doc_id_notion_raises_on_missing_id():
    """Verify _extract_doc_id raises ValueError when Notion payload missing data.id."""
    event = WebhookEvent(
        source="notion",
        payload={"data": {}},  # Missing 'id'
        event_type="page.updated"
    )

    with pytest.raises(ValueError, match="Notion payload missing 'data.id'"):
        _extract_doc_id("notion", event)


@pytest.mark.unit
def test_extract_doc_id_github_raises_on_missing_issue_id():
    """Verify _extract_doc_id raises ValueError when GitHub payload missing issue.id."""
    event = WebhookEvent(
        source="github",
        payload={"issue": {}, "repository": {"full_name": "org/repo"}},  # Missing 'id'
        event_type="issues.opened"
    )

    with pytest.raises(ValueError, match="GitHub payload missing 'issue.id'"):
        _extract_doc_id("github", event)


@pytest.mark.unit
def test_extract_doc_id_mismatched_source_raises_payload_error():
    """Verify _extract_doc_id raises ValueError when source parameter doesn't match payload structure."""
    # Create a valid WebhookEvent with notion source
    event = WebhookEvent(
        source="notion",
        payload={"data": {"id": "test"}},
        event_type="page.updated"
    )

    # Pass "github" as source but event has notion payload structure
    # This simulates a programming error where source parameter and payload structure don't match
    with pytest.raises(ValueError, match="GitHub payload missing 'issue.id'"):
        _extract_doc_id("github", event)
