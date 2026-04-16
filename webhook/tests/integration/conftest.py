import os
import sys
import pytest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent.parent))

def _is_ci():
    return os.getenv("CI") is not None

def _get_redis_url():
    if _is_ci():
        # CI: Testcontainers로 자동 관리 (추후 구현)
        return os.getenv("REDIS_URL", "redis://localhost:6379")
    else:
        # 로컬: docker-compose.test.yml의 고정 포트
        return "redis://localhost:6380"

@pytest.fixture
async def redis_client():
    from redis.asyncio import Redis

    url = _get_redis_url()
    redis = Redis.from_url(url, decode_responses=True)

    yield redis

    await redis.aclose()
