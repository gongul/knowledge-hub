"""Root conftest: isolate service module namespaces for multi-service test runs.

Problem: webhook/, ingestion/, query/ each have their own config.py. When pytest
runs tests from multiple services together, all service directories are on sys.path
simultaneously, so `from config import settings` is ambiguous.

Solution:
  pytest_pycollect_makemodule  — fires before each test module is imported (collection).
                                  Sets sys.path[0] to the right service dir so module-level
                                  imports (`from embedder import embed`) use the right config.
  pytest_runtest_setup         — fires before each test executes.
                                  Resets sys.path[0] and clears 'config' from sys.modules
                                  for deferred imports (`from worker import run` inside tests).
"""
from __future__ import annotations

import os
import sys
from pathlib import Path

# IMPORTANT: Set these BEFORE any imports that might load config.py
# Set required environment variables before any imports
# These must match the field names in config.py Settings class
# API keys must be at least 20 characters per config.py validation
os.environ["DATABASE_URL"] = "postgresql+asyncpg://test:test@localhost:5433/test"
os.environ["NOTION_API_KEY"] = "test-notion-api-key-for-testing-purposes-only-min-length-20"
os.environ["GITHUB_TOKEN"] = "test-github-token-for-testing-purposes-only-min-length-20"
os.environ["OPENAI_API_KEY"] = "test-openai-api-key-for-testing-purposes-only-min-length-20"
os.environ["ANTHROPIC_API_KEY"] = "test-anthropic-api-key-for-testing-purposes-only-min-length-20"
os.environ["REDIS_URL"] = "redis://localhost:6380"

_ROOT = Path(__file__).parent

_SERVICES: dict[str, str] = {
    "ingestion": str(_ROOT / "ingestion"),
    "webhook":   str(_ROOT / "webhook"),
    "query":     str(_ROOT / "query"),
}

# Force config reload for each service to pick up environment variables
for svc_name, svc_dir in _SERVICES.items():
    config_path = Path(svc_dir) / "config.py"
    if config_path.exists():
        # Clear and reload config module to pick up env vars
        sys.modules.pop(f"{svc_name}.config", None)


def _activate_service(item_path: str) -> None:
    for svc, svc_dir in _SERVICES.items():
        if f"/{svc}/tests/" in item_path:
            if svc_dir in sys.path:
                sys.path.remove(svc_dir)
            sys.path.insert(0, svc_dir)
            sys.modules.pop("config", None)
            break


def pytest_pycollect_makemodule(module_path: Path, parent) -> None:  # noqa: ANN001
    """Set correct service path before each test module is imported (collection time)."""
    _activate_service(str(module_path))
    return None  # use default Module collector


def pytest_runtest_setup(item) -> None:  # noqa: ANN001
    """Reset service path before each test runs (execution time)."""
    _activate_service(str(item.fspath))
