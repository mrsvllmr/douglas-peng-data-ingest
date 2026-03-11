"""Pydantic models for wrapping Adaptive Cards in the Teams webhook payload format.

The Teams incoming webhook API expects a specific JSON envelope around any Adaptive
Card content.  This module provides :class:`TeamsPayload` and
:class:`AdaptiveCardAttachment` to build that envelope in a type-safe way and
serialise it to the camelCase key names required by the API.
"""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, ConfigDict, Field

# MIME type required by the Teams webhook API for Adaptive Card attachments.
ADAPTIVE_CARD_CONTENT_TYPE = "application/vnd.microsoft.card.adaptive"

# Top-level message type required by the Teams webhook API.
MESSAGE_TYPE = "message"


class AdaptiveCardAttachment(BaseModel):
    """Teams webhook attachment that wraps a single Adaptive Card payload.

    Field names are serialised to camelCase (via ``alias``) to satisfy the
    Teams webhook API contract.  Use ``model_dump(by_alias=True)`` or the
    :meth:`TeamsPayload.to_dict` helper for serialisation.

    Attributes:
        content_type: MIME type identifying this as an Adaptive Card attachment.
        content_url: Always ``None``; included for API completeness.
        content: The raw Adaptive Card dict (arbitrary JSON object).

    """

    model_config = ConfigDict(populate_by_name=True)

    content_type: str = Field(
        default=ADAPTIVE_CARD_CONTENT_TYPE,
        alias="contentType",
    )
    content_url: None = Field(default=None, alias="contentUrl")
    content: dict[str, Any] = Field(alias="content")


class TeamsPayload(BaseModel):
    """Teams webhook payload envelope containing one or more Adaptive Card attachments.

    Represents the complete JSON body for a POST request to an MS Teams incoming
    webhook URL.

    Example:
        >>> card = {"type": "AdaptiveCard", "version": "1.5", "body": []}
        >>> payload = TeamsPayload.from_card(card)
        >>> payload.to_dict()
        {'type': 'message', 'attachments': [{'contentType': '...', ...}]}

    """

    type: str = MESSAGE_TYPE
    attachments: list[AdaptiveCardAttachment]

    @classmethod
    def from_card(cls, card: dict[str, Any]) -> TeamsPayload:
        """Wrap an Adaptive Card dict in the Teams webhook payload envelope.

        Args:
            card: An Adaptive Card dict (e.g. with ``$schema``, ``type``,
                ``version``, and ``body`` keys).

        Returns:
            A :class:`TeamsPayload` with a single attachment wrapping *card*.

        """
        return cls(attachments=[AdaptiveCardAttachment(content=card)])

    def to_dict(self) -> dict[str, Any]:
        """Serialise to a dict suitable for use as a JSON POST body.

        Alias names (camelCase) are used in the output to satisfy the Teams
        webhook API contract.

        Returns:
            A dict with camelCase field names as required by the Teams API.

        """
        return self.model_dump(by_alias=True)
