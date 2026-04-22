# ingestion/tests/unit/test_tagger.py
import json
from datetime import datetime
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from exceptions import TaggingError
from schemas import NormalizedDocument, TagResult
from tagger import tag


def _make_doc(content: str = "content", title: str = "Title") -> NormalizedDocument:
    return NormalizedDocument(
        doc_id="doc1",
        source="notion",
        source_url="http://x",
        title=title,
        content_markdown=content,
        author=None,
        created_at=datetime(2024, 1, 1),
        updated_at=datetime(2024, 1, 1),
    )


def _mock_claude_response(json_str: str) -> MagicMock:
    mock_content = MagicMock()
    mock_content.text = json_str
    mock_response = MagicMock()
    mock_response.content = [mock_content]
    return mock_response


@pytest.mark.unit
async def test_tag_returns_tag_result():
    valid_json = json.dumps({"tags": ["python", "async", "redis"], "category": "backend"})
    mock_client = AsyncMock()
    mock_client.messages.create = AsyncMock(return_value=_mock_claude_response(valid_json))

    with patch("tagger._client", mock_client):
        result = await tag(_make_doc())

    assert isinstance(result, TagResult)
    assert "python" in result.tags
    assert result.category == "backend"


@pytest.mark.unit
async def test_tag_invalid_json_raises_tagging_error():
    """Test that invalid JSON raises TaggingError instead of returning empty result."""
    mock_client = AsyncMock()
    mock_client.messages.create = AsyncMock(
        return_value=_mock_claude_response("not valid json")
    )

    with patch("tagger._client", mock_client):
        with pytest.raises(TaggingError):
            await tag(_make_doc())


@pytest.mark.unit
async def test_tag_truncates_long_content():
    long_content = "word " * 10000
    doc = _make_doc(content=long_content)

    captured_prompt: list[str] = []

    async def capture_create(**kwargs):
        for msg in kwargs.get("messages", []):
            captured_prompt.append(msg.get("content", ""))
        return _mock_claude_response(json.dumps({"tags": [], "category": None}))

    mock_client = AsyncMock()
    mock_client.messages.create = capture_create

    with patch("tagger._client", mock_client):
        await tag(doc)

    assert captured_prompt
    sent_content = captured_prompt[0]
    assert len(sent_content) < len(long_content)


@pytest.mark.unit
async def test_tag_invalid_json_raises_tagging_error():
    """Test that invalid JSON raises TaggingError instead of returning empty result."""
    mock_client = AsyncMock()
    mock_client.messages.create = AsyncMock(
        return_value=_mock_claude_response("not valid json")
    )

    with patch("tagger._client", mock_client):
        with pytest.raises(TaggingError):
            await tag(_make_doc())
