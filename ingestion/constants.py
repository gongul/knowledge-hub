# ingestion/constants.py
"""Centralized constants for the ingestion service.

This module extracts all magic numbers used throughout the ingestion service
to improve maintainability and make configuration explicit.

All constants are typed and documented to support mypy type checking.
"""

# Redis Streams configuration
STREAM_NAME: str = "knowledge_hub_events"
CONSUMER_GROUP: str = "ingestion_group"
DLQ_STREAM: str = "knowledge_hub_events_dlq"

# Debounce configuration
DEBOUNCE_TTL_SECONDS: int = 300  # 5 minutes

# Text chunking configuration
MIN_CHUNK_TOKENS: int = 100
DEFAULT_MAX_TOKENS: int = 1000
DEFAULT_OVERLAP_RATIO: float = 0.2  # 20% overlap

# Embedding configuration
DEFAULT_EMBED_BATCH_SIZE: int = 100
EMBEDDING_DIMENSION: int = 1536  # OpenAI text-embedding-3-small

# External API concurrency limits
NOTION_MAX_CONCURRENT: int = 3  # Notion rate limit: 3 req/s
GITHUB_MAX_CONCURRENT: int = 10

# Timeout configuration
DEFAULT_HTTP_TIMEOUT: float = 30.0  # seconds
DB_STATEMENT_TIMEOUT_MS: int = 30000  # 30 seconds

# Size limits
MAX_DOCUMENT_SIZE_BYTES: int = 50 * 1024 * 1024  # 50MB

# Cache configuration
HASH_CACHE_MAX_SIZE: int = 10_000
HASH_CACHE_TTL_SECONDS: int = 300  # 5 minutes
