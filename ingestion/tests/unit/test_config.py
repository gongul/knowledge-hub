import os
import pytest
from pydantic import ValidationError

from config import Settings


@pytest.fixture(autouse=True)
def clean_environment():
    """각 테스트 전후로 환경변수 정리하여 테스트 격리 보장"""
    # 테스트 전: 현재 환경변수 백업
    original_env = os.environ.copy()
    yield
    # 테스트 후: 원래 환경으로 복원
    os.environ.clear()
    os.environ.update(original_env)


@pytest.mark.unit
def test_config_fails_without_database_url():
    """DATABASE_URL 미설정 시 ValidationError 발생해야 함"""
    # 환경변수에서 DATABASE_URL 제거
    if "DATABASE_URL" in os.environ:
        del os.environ["DATABASE_URL"]

    with pytest.raises(ValidationError) as exc_info:
        Settings()

    # 에러 메시지에 database_url이 포함되어 있는지 확인
    assert "database_url" in str(exc_info.value).lower()


@pytest.mark.unit
def test_config_fails_with_default_credentials():
    """기본 khub_local 패스워드로 시작 시 ValueError 발생해야 함"""
    os.environ["DATABASE_URL"] = "postgresql+asyncpg://khub:khub_local@localhost:5432/knowledge_hub"
    os.environ["REDIS_URL"] = "redis://localhost:6379"
    os.environ["NOTION_API_KEY"] = "secret_test_key"
    os.environ["GITHUB_TOKEN"] = "ghp_test_token"
    os.environ["OPENAI_API_KEY"] = "sk-test-key"
    os.environ["ANTHROPIC_API_KEY"] = "sk-ant-test-key"

    with pytest.raises(ValueError) as exc_info:
        Settings()

    assert "기본 패스워드" in str(exc_info.value) or "default password" in str(exc_info.value).lower()


@pytest.mark.unit
def test_config_accepts_valid_credentials():
    """유효한 환경변수로 Settings 로드 성공해야 함"""
    os.environ["DATABASE_URL"] = "postgresql+asyncpg://user:secure_password@localhost:5432/knowledge_hub"
    os.environ["REDIS_URL"] = "redis://localhost:6379"
    os.environ["NOTION_API_KEY"] = "secret_abc123def456789012345"  # 27 chars
    os.environ["GITHUB_TOKEN"] = "ghp_valid_token_123456789012345"  # 32 chars
    os.environ["OPENAI_API_KEY"] = "sk-proj-valid-key-abcdefghijk"  # 29 chars
    os.environ["ANTHROPIC_API_KEY"] = "sk-ant-api-key-valid-abcdefghijk1234567890"  # 45 chars

    settings = Settings()

    assert settings.database_url == "postgresql+asyncpg://user:secure_password@localhost:5432/knowledge_hub"
    assert settings.notion_api_key == "secret_abc123def456789012345"
    assert settings.github_token == "ghp_valid_token_123456789012345"


@pytest.mark.unit
def test_api_key_placeholder_rejected():
    """placeholder 값 API 키 거부해야 함"""
    # NOTION_API_KEY placeholder 테스트
    os.environ["DATABASE_URL"] = "postgresql+asyncpg://user:secure_password@localhost:5432/knowledge_hub"
    os.environ["REDIS_URL"] = "redis://localhost:6379"
    os.environ["NOTION_API_KEY"] = "secret_XXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXX"
    os.environ["GITHUB_TOKEN"] = "ghp_XXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXX"
    os.environ["OPENAI_API_KEY"] = "sk-XXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXX"
    os.environ["ANTHROPIC_API_KEY"] = "sk-ant-XXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXX"

    with pytest.raises(ValueError) as exc_info:
        Settings()

    # 최소한 하나의 placeholder 검증이 트리거되어야 함
    error_msg = str(exc_info.value).lower()
    assert "placeholder" in error_msg or "invalid" in error_msg or "xxx" in error_msg
