"""Unit tests for the teams_notifier Pydantic models."""

from __future__ import annotations

import pytest

from teams_notifier.models import AdaptiveCardAttachment, TeamsPayload

SAMPLE_CARD: dict = {
    "type": "AdaptiveCard",
    "version": "1.5",
    "body": [{"type": "TextBlock", "text": "Hello, world!"}],
}


@pytest.mark.unit
def test_teams_payload_from_card_creates_envelope() -> None:
    payload = TeamsPayload.from_card(SAMPLE_CARD)

    result = payload.to_dict()

    assert result["type"] == "message"
    assert len(result["attachments"]) == 1
    attachment = result["attachments"][0]
    assert attachment["contentType"] == "application/vnd.microsoft.card.adaptive"
    assert attachment["contentUrl"] is None
    assert attachment["content"] == SAMPLE_CARD


@pytest.mark.unit
def test_teams_payload_type_is_message() -> None:
    payload = TeamsPayload.from_card(SAMPLE_CARD)

    assert payload.type == "message"


@pytest.mark.unit
def test_teams_payload_has_single_attachment() -> None:
    payload = TeamsPayload.from_card(SAMPLE_CARD)

    assert len(payload.attachments) == 1


@pytest.mark.unit
def test_attachment_content_type() -> None:
    attachment = AdaptiveCardAttachment(content=SAMPLE_CARD)

    assert attachment.content_type == "application/vnd.microsoft.card.adaptive"


@pytest.mark.unit
def test_attachment_content_url_is_none() -> None:
    attachment = AdaptiveCardAttachment(content=SAMPLE_CARD)

    assert attachment.content_url is None


@pytest.mark.unit
def test_attachment_content_matches_input() -> None:
    attachment = AdaptiveCardAttachment(content=SAMPLE_CARD)

    assert attachment.content == SAMPLE_CARD


@pytest.mark.unit
def test_to_dict_uses_camel_case_keys() -> None:
    payload = TeamsPayload.from_card(SAMPLE_CARD)

    result = payload.to_dict()
    attachment = result["attachments"][0]

    assert "contentType" in attachment
    assert "contentUrl" in attachment
    assert "content" in attachment


@pytest.mark.unit
def test_to_dict_structure() -> None:
    payload = TeamsPayload.from_card(SAMPLE_CARD)

    result = payload.to_dict()

    expected = {
        "type": "message",
        "attachments": [
            {
                "contentType": "application/vnd.microsoft.card.adaptive",
                "contentUrl": None,
                "content": SAMPLE_CARD,
            },
        ],
    }
    assert result == expected


@pytest.mark.unit
def test_from_card_with_adaptive_card_v15() -> None:
    card_v15: dict = {
        "$schema": "http://adaptivecards.io/schemas/adaptive-card.json",
        "type": "AdaptiveCard",
        "version": "1.5",
        "body": [
            {
                "type": "TextBlock",
                "text": "Notification",
                "weight": "Bolder",
                "size": "Medium",
            },
        ],
    }

    payload = TeamsPayload.from_card(card_v15)
    result = payload.to_dict()

    assert result["attachments"][0]["content"] == card_v15
