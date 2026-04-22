from unittest.mock import AsyncMock

import pytest


@pytest.fixture
def mock_redis():
    redis = AsyncMock()
    redis.xadd = AsyncMock(return_value="1234-0")
    redis.close = AsyncMock()
    return redis
