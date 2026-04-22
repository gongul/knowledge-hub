import socket
from re import compile, IGNORECASE

from pydantic import Field, ValidationError, ValidationInfo, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        populate_by_name=True,
    )

    # Database — 필수 항목, 기본값 없음
    database_url: str = Field(...)

    db_pool_size: int = Field(default=5, ge=1, le=50, alias="DB_POOL_SIZE")
    db_max_overflow: int = Field(default=10, ge=0, le=100, alias="DB_MAX_OVERFLOW")
    embedding_dimension: int = 1536
    embed_batch_size: int = 100
    tagger_max_tokens: int = 2000
    process_concurrency: int = 5

    redis_url: str = "redis://localhost:6379"
    consumer_name: str = Field(default_factory=socket.gethostname)

    # API Keys — 필수 항목, 기본값 없음
    notion_api_key: str = Field(...)
    notion_api_base: str = "https://api.notion.com/v1"
    github_token: str = Field(...)
    github_api_base: str = "https://api.github.com"

    openai_api_key: str = Field(...)
    openai_embedding_model: str = "text-embedding-3-small"
    anthropic_api_key: str = Field(...)
    anthropic_model: str = "claude-sonnet-4-6"

    @field_validator("database_url")
    @classmethod
    def reject_default_credentials(cls, v: str) -> str:
        """기본 패스워드(khub_local, khub:khub) 거부"""
        default_patterns = [
            "khub_local",
            "khub:khub",
            ":password@",  # 명백한 기본값 패턴 (콜론으로 감싸서 정확히 매칭)
        ]
        v_lower = v.lower()
        for pattern in default_patterns:
            if pattern in v_lower:
                raise ValueError(
                    f"기본 패스워드 사용 불가: '{pattern}' 포함된 DATABASE_URL은 보안상 허용되지 않습니다"
                )
        return v

    @field_validator("notion_api_key", "github_token", "openai_api_key", "anthropic_api_key")
    @classmethod
    def reject_placeholder_api_keys(cls, v: str, info: ValidationInfo) -> str:
        """placeholder API 키 거부 (XXX... 패턴)"""
        # X 문자가 10개 이상 반복되는 패턴 감지 (대소문자 구분 없음)
        placeholder_pattern = compile(r"x{10,}", IGNORECASE)
        if placeholder_pattern.search(v):
            field_name = info.field_name
            raise ValueError(
                f"placeholder API 키 사용 불가: {field_name}에 유효한 키를 설정하세요"
            )

        # API 키 길이 검증 (최소 20자)
        if len(v) < 20:
            field_name = info.field_name
            raise ValueError(
                f"API 키 길이 부족: {field_name}는 최소 20자 이상이어야 합니다"
            )

        return v


def get_settings() -> Settings:
    """Settings 인스턴스를 지연 로드 (테스트 환경에서 필요)"""
    return Settings()


# 프로덕션에서는 즉시 로드 시도
try:
    settings = get_settings()
except ValidationError:
    # 환경변수 설정되지 않은 경우 (테스트 등) - 나중에 명시적 로드 필요
    settings = None
