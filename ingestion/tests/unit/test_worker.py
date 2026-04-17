import json
from unittest.mock import AsyncMock, MagicMock

import pytest

from worker import Worker


def _make_worker(pipeline=None, redis=None, http_client=None):
    mock_pipeline = pipeline or AsyncMock()
    mock_pipeline.run = AsyncMock(return_value=MagicMock(status="processed"))
    mock_redis = redis or AsyncMock()
    mock_http_client = http_client or MagicMock()
    return Worker(redis=mock_redis, pipeline=mock_pipeline, http_client=mock_http_client)


def _make_msg(source: str, doc_id_val: str) -> tuple[bytes, dict]:
    if source == "notion":
        payload = {"data": {"id": doc_id_val}}
    else:
        payload = {"issue": {"id": int(doc_id_val)}, "repository": {"full_name": "org/repo"}}

    event = {
        "source": source,
        "event_type": "page.updated" if source == "notion" else "issues.opened",
        "payload": payload,
    }
    msg_id = b"123-0"
    fields = {b"data": json.dumps(event).encode()}
    return msg_id, fields


@pytest.mark.unit
async def test_worker_skips_debounced_doc():
    mock_redis = AsyncMock()
    mock_redis.set = AsyncMock(return_value=None)  # None = key already existed
    mock_redis.xack = AsyncMock()
    mock_pipeline = AsyncMock()

    worker = _make_worker(pipeline=mock_pipeline, redis=mock_redis)
    msg_id, fields = _make_msg("notion", "abc123")

    await worker.process(msg_id, fields, consumer_group="ingestion_group")

    mock_pipeline.run.assert_not_called()
    mock_redis.xack.assert_called_once()


@pytest.mark.unit
async def test_worker_processes_new_event():
    mock_redis = AsyncMock()
    mock_redis.set = AsyncMock(return_value=True)  # True = key newly set
    mock_pipeline = AsyncMock()
    mock_pipeline.run = AsyncMock(return_value=MagicMock(status="processed"))

    worker = _make_worker(pipeline=mock_pipeline, redis=mock_redis)
    msg_id, fields = _make_msg("notion", "abc123")

    await worker.process(msg_id, fields, consumer_group="ingestion_group")

    mock_pipeline.run.assert_called_once()


@pytest.mark.unit
async def test_worker_selects_notion_fetcher():
    from fetchers.notion import NotionFetcher

    mock_redis = AsyncMock()
    mock_redis.set = AsyncMock(return_value=True)
    mock_pipeline = AsyncMock()
    mock_pipeline.run = AsyncMock(return_value=MagicMock(status="processed"))

    worker = _make_worker(pipeline=mock_pipeline, redis=mock_redis)
    msg_id, fields = _make_msg("notion", "abc123")

    await worker.process(msg_id, fields, consumer_group="ingestion_group")

    fetcher_arg = mock_pipeline.run.call_args[0][0]
    assert isinstance(fetcher_arg, NotionFetcher)


@pytest.mark.unit
async def test_worker_selects_github_fetcher():
    from fetchers.github import GitHubFetcher

    mock_redis = AsyncMock()
    mock_redis.set = AsyncMock(return_value=True)
    mock_pipeline = AsyncMock()
    mock_pipeline.run = AsyncMock(return_value=MagicMock(status="processed"))

    worker = _make_worker(pipeline=mock_pipeline, redis=mock_redis)
    msg_id, fields = _make_msg("github", "456")

    await worker.process(msg_id, fields, consumer_group="ingestion_group")

    fetcher_arg = mock_pipeline.run.call_args[0][0]
    assert isinstance(fetcher_arg, GitHubFetcher)
