import socket

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env")

    database_url: str = "postgresql+asyncpg://khub:khub_local@localhost:5432/knowledge_hub"
    db_pool_size: int = 5
    db_max_overflow: int = 10
    embedding_dimension: int = 1536
    embed_batch_size: int = 100
    tagger_max_tokens: int = 2000
    process_concurrency: int = 5

    redis_url: str = "redis://localhost:6379"
    consumer_name: str = Field(default_factory=socket.gethostname)

    notion_api_key: str = "dummy"
    notion_api_base: str = "https://api.notion.com/v1"
    github_token: str = "dummy"
    github_api_base: str = "https://api.github.com"

    openai_api_key: str = "dummy"
    openai_embedding_model: str = "text-embedding-3-small"
    anthropic_api_key: str = "dummy"
    anthropic_model: str = "claude-sonnet-4-6"


settings = Settings()
