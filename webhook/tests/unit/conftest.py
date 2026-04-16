import os
import sys
from pathlib import Path
from unittest.mock import AsyncMock

import pytest

# webhook 디렉토리를 PYTHONPATH에 추가
sys.path.insert(0, str(Path(__file__).parent.parent.parent))

# 테스트용 환경변수 설정
os.environ.setdefault("GITHUB_WEBHOOK_SECRET", "test-github-secret")
os.environ.setdefault("NOTION_WEBHOOK_SECRET", "test-notion-secret")


@pytest.fixture
def mock_redis():
    redis = AsyncMock()
    redis.xadd = AsyncMock(return_value="1234-0")
    redis.close = AsyncMock()
    return redis
