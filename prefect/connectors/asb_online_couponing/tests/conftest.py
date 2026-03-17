"""Shared pytest fixtures for ASB Online Couponing connector tests."""

import sys
from pathlib import Path

# Make connector src importable without package prefix
CONNECTOR_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(CONNECTOR_DIR))
