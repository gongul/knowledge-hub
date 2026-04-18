# ingestion/tests/integration/test_debounce_integration.py
import asyncio

import pytest
import pytest_asyncio
from redis.asyncio import Redis

DEBOUNCE_KEY = "debounce:test_doc_integration"
DEBOUNCE_TTL = 2  # short TTL for tests


@pytest_asyncio.fixture
async def redis_client(redis_container):
    host = redis_container.get_container_host_ip()
    port = redis_container.get_exposed_port(6379)
    url = f"redis://{host}:{port}"
    client = Redis.from_url(url, decode_responses=False)
    yield client
    await client.delete(DEBOUNCE_KEY)
    await client.aclose()


@pytest.mark.integration
async def test_debounce_first_call_returns_true(redis_client):
    result = await redis_client.set(DEBOUNCE_KEY, 1, ex=DEBOUNCE_TTL, nx=True)
    assert result is True


@pytest.mark.integration
async def test_debounce_second_call_returns_none(redis_client):
    await redis_client.set(DEBOUNCE_KEY, 1, ex=DEBOUNCE_TTL, nx=True)
    result = await redis_client.set(DEBOUNCE_KEY, 1, ex=DEBOUNCE_TTL, nx=True)
    assert result is None


@pytest.mark.integration
async def test_debounce_key_expires_and_resets(redis_client):
    await redis_client.set(DEBOUNCE_KEY, 1, ex=1, nx=True)
    await asyncio.sleep(1.1)
    result = await redis_client.set(DEBOUNCE_KEY, 1, ex=1, nx=True)
    assert result is True
