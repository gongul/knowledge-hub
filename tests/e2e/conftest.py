import os
import pytest

def _is_ci() -> bool:
    return os.getenv("CI") is not None

@pytest.fixture(scope="session")
def redis_url() -> str:
    if _is_ci():
        # CI: Testcontainers
        return os.getenv("REDIS_URL", "redis://localhost:6380")
    else:
        # 로컬: docker-compose.test.yml
        return os.getenv("TEST_REDIS_URL", "redis://localhost:6380")

@pytest.fixture(scope="session")
def postgres_url() -> str:
    if _is_ci():
        # CI: Testcontainers
        return os.getenv("DATABASE_URL", "postgresql+asyncpg://test:test@localhost:5433/knowledge_hub_test")
    else:
        # 로컬: docker-compose.test.yml
        return os.getenv("TEST_DATABASE_URL", "postgresql+asyncpg://test:test@localhost:5433/knowledge_hub_test")
