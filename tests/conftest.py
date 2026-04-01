"""
Conftest: stub out snowflake.connector so tests run without live credentials.
"""
import sys
from unittest.mock import MagicMock

# Insert stub modules before any test file imports data_quality
snowflake_stub = MagicMock()
sys.modules.setdefault("snowflake", snowflake_stub)
sys.modules.setdefault("snowflake.connector", snowflake_stub.connector)
