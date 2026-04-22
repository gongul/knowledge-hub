# Ingestion service test configuration.
# sys.path and module isolation is handled by the root conftest.py hooks.
# Environment variables are managed exclusively via pyproject.toml [tool.pytest.ini_options] env.

import sys
from pathlib import Path

# Add ingestion directory to path for imports
ingestion_dir = str(Path(__file__).parent.parent)
sys.path.insert(0, ingestion_dir)
