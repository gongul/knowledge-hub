# ingestion/tests/unit/test_worker_security.py
import json
import pytest
from unittest.mock import MagicMock, patch
from schemas import WebhookEvent


def test_webhook_event_rejects_missing_source():
    """source 필드 누락 시 ValidationError."""
    from pydantic import ValidationError
    with pytest.raises(ValidationError):
        WebhookEvent(**{"payload": {}, "event_type": "update"})


def test_webhook_event_rejects_invalid_source():
    """허용되지 않는 source 값 거부."""
    from pydantic import ValidationError
    with pytest.raises(ValidationError):
        WebhookEvent(source="slack", payload={}, event_type="update")


def test_webhook_event_accepts_notion():
    """유효한 Notion 이벤트 파싱 성공."""
    event = WebhookEvent(
        source="notion",
        payload={"data": {"id": "abc-123"}},
        event_type="page_update",
    )
    assert event.source == "notion"
    assert event.payload["data"]["id"] == "abc-123"


def test_webhook_event_accepts_github():
    """유효한 GitHub 이벤트 파싱 성공."""
    event = WebhookEvent(
        source="github",
        payload={"repository": {"full_name": "org/repo"}, "issue": {"id": 999}},
        event_type="issues",
    )
    assert event.source == "github"


@pytest.fixture
def parse_event_safely():
    """Mock config and import _parse_event_safely function."""
    with patch('config.settings', MagicMock()):
        from worker import _parse_event_safely
        return _parse_event_safely


def test_parse_event_safely_returns_none_on_invalid_json(parse_event_safely):
    """손상된 JSON 바이트를 받으면 None 반환, 예외 전파 없음."""
    result = parse_event_safely(b"{invalid json", b"msg-001")
    assert result is None


def test_parse_event_safely_returns_none_on_missing_source(parse_event_safely):
    """source 필드 없는 JSON을 받으면 None 반환."""
    raw = json.dumps({"payload": {}, "event_type": "update"}).encode()
    result = parse_event_safely(raw, b"msg-002")
    assert result is None


def test_parse_event_safely_returns_event_on_valid_data(parse_event_safely):
    """유효한 JSON+스키마를 받으면 WebhookEvent 반환."""
    raw = json.dumps({
        "source": "notion",
        "payload": {"data": {"id": "page-abc"}},
        "event_type": "page_update",
    }).encode()
    result = parse_event_safely(raw, b"msg-003")
    assert result is not None
    assert result.source == "notion"


def test_parse_event_safely_returns_event_but_missing_payload_fields(parse_event_safely):
    """Valid schema but payload missing required nested fields still parses successfully."""
    from worker import _parse_event_safely
    raw = json.dumps({
        "source": "notion",
        "payload": {"data": {}},  # Missing 'id'
        "event_type": "page_update",
    }).encode()
    result = _parse_event_safely(raw, b"msg-004")
    # Should parse successfully (valid schema) even though payload is incomplete
    assert result is not None
    assert result.source == "notion"
    assert result.payload == {"data": {}}
