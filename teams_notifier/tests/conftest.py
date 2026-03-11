"""Shared fixtures for teams_notifier tests."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from teams_notifier.config import NotifierConfig, load_config

_DATA_DIR = Path(__file__).parent / "data"


@pytest.fixture
def sample_config_path() -> Path:
    """Return the path to the sample test config YAML."""
    return _DATA_DIR / "sample_config.yaml"


@pytest.fixture
def sample_config(sample_config_path: Path) -> NotifierConfig:
    """Return a loaded NotifierConfig from the sample test config."""
    return load_config(sample_config_path)


@pytest.fixture
def mock_webhook_response() -> dict[str, Any]:
    """Return a mock successful webhook response dict."""
    return {"status_code": 200, "success": True, "retries": 0}


@pytest.fixture
def sample_card_dict() -> dict[str, Any]:
    """Return a minimal valid Adaptive Card v1.5 dict."""
    return {
        "$schema": "https://adaptivecards.io/schemas/adaptive-card.json",
        "type": "AdaptiveCard",
        "version": "1.5",
        "body": [
            {
                "type": "TextBlock",
                "text": "Test card",
                "weight": "Bolder",
            },
        ],
    }


@pytest.fixture
def issue_card_dict() -> dict[str, Any]:
    """Return the issue card from plans/card.json as a dict."""
    card_path = Path(__file__).parent.parent.parent / "plans" / "card.json"
    return json.loads(card_path.read_text(encoding="utf-8"))
