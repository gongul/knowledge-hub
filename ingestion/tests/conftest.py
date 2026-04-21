# Ingestion service test configuration.
# sys.path and module isolation is handled by the root conftest.py hooks.

import os
import sys
from pathlib import Path

import pytest


# Add ingestion directory to path for imports
ingestion_dir = str(Path(__file__).parent.parent)
sys.path.insert(0, ingestion_dir)


# Set required environment variables before any imports
# These must match the field names in config.py Settings class
# API keys must be at least 20 characters per config.py validation
os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://test:test@localhost:5433/test")
os.environ.setdefault("NOTION_API_KEY", "test-notion-api-key-for-testing-purposes-only-min-length-20")
os.environ.setdefault("GITHUB_TOKEN", "test-github-token-for-testing-purposes-only-min-length-20")
os.environ.setdefault("OPENAI_API_KEY", "test-openai-api-key-for-testing-purposes-only-min-length-20")
os.environ.setdefault("ANTHROPIC_API_KEY", "test-anthropic-api-key-for-testing-purposes-only-min-length-20")
os.environ.setdefault("REDIS_URL", "redis://localhost:6380")
