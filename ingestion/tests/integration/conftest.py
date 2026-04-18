# ingestion/tests/integration/conftest.py
import pytest
import pytest_asyncio
from testcontainers.postgres import PostgresContainer
from testcontainers.redis import RedisContainer


@pytest.fixture(scope="module")
def postgresql():
    # Use pgvector image to support CREATE EXTENSION vector
    with PostgresContainer("pgvector/pgvector:pg16") as pg:
        yield pg


@pytest.fixture(scope="module")
def redis_container():
    with RedisContainer("redis:7") as r:
        yield r
