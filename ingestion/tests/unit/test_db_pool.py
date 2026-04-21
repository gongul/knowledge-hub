import pytest
from unittest.mock import patch
import os


def test_engine_pool_pre_ping_enabled():
    """pool_pre_ping=True 설정 확인."""
    import importlib
    import database
    importlib.reload(database)
    assert database.engine.pool._pre_ping is True


def test_engine_pool_recycle_set():
    """pool_recycle이 양수 값으로 설정 확인."""
    import importlib
    import database
    importlib.reload(database)
    assert database.engine.pool._recycle > 0


def test_config_db_pool_size_from_env():
    """DB_POOL_SIZE 환경변수가 config.db_pool_size에 반영."""
    with patch.dict(os.environ, {
        "DB_POOL_SIZE": "20",
        "DATABASE_URL": "postgresql+asyncpg://app:pass@db/hub",
        "NOTION_API_KEY": "secret_" + "a" * 40,
        "GITHUB_TOKEN": "ghp_" + "a" * 36,
        "OPENAI_API_KEY": "sk-" + "a" * 48,
        "ANTHROPIC_API_KEY": "sk-ant-" + "a" * 96,
    }):
        import importlib
        import config
        importlib.reload(config)
        s = config.Settings()
        assert s.db_pool_size == 20


def test_config_db_max_overflow_from_env():
    """DB_MAX_OVERFLOW 환경변수가 config.db_max_overflow에 반영."""
    with patch.dict(os.environ, {
        "DB_MAX_OVERFLOW": "30",
        "DATABASE_URL": "postgresql+asyncpg://app:pass@db/hub",
        "NOTION_API_KEY": "secret_" + "a" * 40,
        "GITHUB_TOKEN": "ghp_" + "a" * 36,
        "OPENAI_API_KEY": "sk-" + "a" * 48,
        "ANTHROPIC_API_KEY": "sk-ant-" + "a" * 96,
    }):
        import importlib
        import config
        importlib.reload(config)
        s = config.Settings()
        assert s.db_max_overflow == 30
