import json
from unittest.mock import AsyncMock

import pytest


@pytest.mark.asyncio
async def test_publish_calls_xadd_with_correct_stream():
    from publishers import publish_event, STREAM_NAME
    redis = AsyncMock()
    event = {"source": "notion", "event_type": "page.updated", "payload": {}, "received_at": "2026-04-16T00:00:00"}

    await publish_event(redis, event)

    redis.xadd.assert_called_once()
    assert redis.xadd.call_args[0][0] == STREAM_NAME


@pytest.mark.asyncio
async def test_publish_wraps_event_in_data_key():
    from publishers import publish_event
    redis = AsyncMock()
    event = {"source": "github", "event_type": "issues.opened", "payload": {"action": "opened"}, "received_at": "2026-04-16T00:00:00"}

    await publish_event(redis, event)

    fields = redis.xadd.call_args[0][1]
    assert "data" in fields
    parsed = json.loads(fields["data"])
    assert parsed["source"] == "github"
    assert parsed["payload"]["action"] == "opened"


@pytest.mark.asyncio
async def test_publish_preserves_korean_without_escaping():
    from publishers import publish_event
    redis = AsyncMock()
    event = {"source": "notion", "event_type": "page.updated", "payload": {"title": "연체 프로세스"}, "received_at": "2026-04-16T00:00:00"}

    await publish_event(redis, event)

    fields = redis.xadd.call_args[0][1]
    assert "연체" in fields["data"]  # ensure_ascii=False 검증
