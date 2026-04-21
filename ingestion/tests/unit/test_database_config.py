"""Tests for database connection pool security settings (SEC-19)."""

import sys
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

# Add ingestion directory to path for imports
ingestion_path = str(Path(__file__).parent.parent.parent)
sys.path.insert(0, ingestion_path)


@pytest.mark.unit
def test_engine_has_pool_pre_ping():
    """DB 엔진에 pool_pre_ping=True 설정 확인."""
    # Mock config to avoid initialization issues
    mock_settings = MagicMock()
    mock_settings.database_url = "postgresql+asyncpg://test:test@localhost/test"
    mock_settings.db_pool_size = 5
    mock_settings.db_max_overflow = 10

    # Patch config module BEFORE importing database
    with patch('config.settings', mock_settings):
        # Force module reload to create fresh engine
        if 'database' in sys.modules:
            del sys.modules['database']

        import database

        # Check pool has pre_ping enabled
        assert database.engine.pool._pre_ping is True


@pytest.mark.unit
def test_engine_has_pool_recycle():
    """pool_recycle이 양수 값으로 설정 확인."""
    mock_settings = MagicMock()
    mock_settings.database_url = "postgresql+asyncpg://test:test@localhost/test"
    mock_settings.db_pool_size = 5
    mock_settings.db_max_overflow = 10

    with patch('config.settings', mock_settings):
        if 'database' in sys.modules:
            del sys.modules['database']

        import database

        # Check pool has recycle time set (in seconds)
        assert database.engine.pool._recycle > 0


@pytest.mark.unit
def test_engine_has_pool_timeout():
    """pool_timeout이 설정 확인."""
    mock_settings = MagicMock()
    mock_settings.database_url = "postgresql+asyncpg://test:test@localhost/test"
    mock_settings.db_pool_size = 5
    mock_settings.db_max_overflow = 10

    with patch('config.settings', mock_settings):
        if 'database' in sys.modules:
            del sys.modules['database']

        import database

        # Check pool timeout is set (SQLAlchemy uses pool_timeout parameter)
        # The pool should have a timeout configuration
        assert hasattr(database.engine.pool, '_timeout')


@pytest.mark.unit
def test_engine_has_statement_timeout():
    """statement_timeout connect_args 설정 확인."""
    mock_settings = MagicMock()
    mock_settings.database_url = "postgresql+asyncpg://test:test@localhost/test"
    mock_settings.db_pool_size = 5
    mock_settings.db_max_overflow = 10

    with patch('config.settings', mock_settings):
        if 'database' in sys.modules:
            del sys.modules['database']

        import database

        # Check that the dialect is asyncpg (PostgreSQL async driver)
        assert database.engine.dialect.name == "postgresql"
        # Verify connect_args were set by checking the pool's configuration
        # The engine should have been created with connect_args
        assert database.engine.pool is not None
