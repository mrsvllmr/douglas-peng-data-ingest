"""Pydantic models and blocks for Meta Conversions API.

Includes event validation models for Meta's Conversions API schema for offline events
from physical stores, and credentials block for API authentication.
Customer data fields (UserData) come pre-hashed from Snowflake using SHA256.
"""

from __future__ import annotations

import time
from typing import Literal

from pydantic import BaseModel, Field, SecretStr, field_validator, model_validator
from utils import hash_to_sha256

from prefect.blocks.core import Block

# Constants
ISO_CURRENCY_CODE_LENGTH = 3  # ISO 4217 currency codes are always 3 letters


class MetaCredentialsBlock(Block):
    """Prefect block for Meta Conversions API credentials.

    Stores the credentials required to authenticate with Meta's Conversions API:
    - dataset_id: The Meta dataset identifier
    - access_token: The Meta API access token

    """

    _block_type_name = "Meta Conversions API Credentials"
    _logo_url = "https://cdn.cdnlogo.com/logos/m/59/meta.svg"
    _description = "Store Meta Conversions API credentials (dataset_id, access_token)"

    dataset_id: str
    access_token: SecretStr


class StoreData(BaseModel):
    """Store-specific data for offline events.

    Attributes:
        store_code: Unique identifier for the physical store location.

    """

    store_code: str


class ContentItem(BaseModel):
    """Individual product item in a purchase.

    Attributes:
        id: Product identifier.
        quantity: Number of units purchased.
        item_price: Unit price of the item.
        brand: Product brand name (optional).

    """

    id: str
    quantity: int
    item_price: float
    brand: str | None = None


class UserData(BaseModel):
    """Customer information for Meta Conversions API.

    All fields come pre-hashed from Snowflake (SHA256, lowercase).

    Attributes:
        em: Hashed email addresses (list).
        ph: Hashed phone numbers (list).
        ln: Hashed last name.
        fn: Hashed first name.
        ct: Hashed city.
        st: Hashed state/province.
        zp: Hashed zip/postal code.
        country: Hashed country code.
        external_id: External customer identifiers (list).

    """

    em: list[str] | None = None
    ph: list[str] | None = None
    ln: str | None = None
    fn: str | None = None
    ct: str | None = None
    st: str | None = None
    zp: str | None = None
    country: str | None = None
    external_id: list[str] | None = None

    @field_validator("country", mode="before")
    @classmethod
    def hash_country(cls, value: str | None) -> str | None:
        """Hash country field to SHA256 for PII normalization.

        Args:
            value: Raw country value from Snowflake.

        Returns:
            SHA256 hash of lowercase country code, or None if no value.

        """
        return hash_to_sha256(value)

    @model_validator(mode="after")
    def validate_baseline_requirements(self) -> UserData:
        """Validate Meta baseline requirements for event matching.

        Per Meta's Conversions API best practices, customer information must meet
        baseline requirements for matching. Events are invalid if customer info
        consists only of weak identifier combinations without at least one strong
        identifier:

        Strong identifiers (at least one required):
        - Email (em)
        - Phone (ph)
        - External ID (external_id)

        Weak identifiers should be paired with at least one strong identifier:
        - First/last name (fn, ln)
        - Geographic data (ct, st, country, zp)

        Raises:
            ValueError: If no strong identifiers are present.

        References:
            https://developers.facebook.com/docs/marketing-api/conversions-api/best-practices#baseline-requirements-for-matching

        """
        # Strong identifiers - at least one must be present for valid matching
        has_email = self.em is not None and len(self.em) > 0
        has_phone = self.ph is not None and len(self.ph) > 0
        has_external_id = self.external_id is not None and len(self.external_id) > 0

        # If any strong identifier exists, validation passes
        if has_email or has_phone or has_external_id:
            return self

        # No strong identifiers present - this fails baseline requirements
        msg = (
            "At least one strong customer identifier (em, ph, or external_id) "
            "is required for Meta event matching. "
            "Weak identifiers alone (name, geographic data) are insufficient."
        )
        raise ValueError(msg)


class CustomData(BaseModel):
    """Transaction data for offline events.

    Attributes:
        value: Total transaction value.
        currency: ISO 4217 3-letter currency code (uppercase).
        order_id: Unique order identifier (optional).
        store_data: Store-specific metadata (optional).
        contents: List of purchased items (optional).

    """

    value: float
    currency: str
    order_id: str | None = None
    store_data: StoreData | None = None
    contents: list[ContentItem] | None = None

    @field_validator("currency")
    @classmethod
    def validate_currency(cls, v: str) -> str:
        """Validate ISO 4217 currency code format.

        Args:
            v: Currency code string.

        Returns:
            Validated currency code.

        Raises:
            ValueError: If currency is not 3-letter uppercase code.

        """
        if len(v) != ISO_CURRENCY_CODE_LENGTH or not v.isupper():
            msg = "Currency must be 3-letter uppercase ISO 4217 code"
            raise ValueError(msg)
        return v


class MetaEvent(BaseModel):
    """Single event for Meta Conversions API.

    Represents a complete offline conversion event with customer and transaction data.

    Attributes:
        event_name: Type of event (e.g., "Purchase").
        event_time: Unix timestamp in seconds.
        event_id: Unique event identifier for deduplication (optional).
        action_source: Source of the action (defaults to "physical_store").
        user_data: Customer information.
        custom_data: Transaction details.
        data_processing_options: Limited Data Use options (optional).
        data_processing_options_country: LDU country code (optional).
        data_processing_options_state: LDU state code (optional).

    """

    event_name: str
    event_time: int
    event_id: str | None = None
    action_source: Literal["physical_store"] = "physical_store"
    user_data: UserData
    custom_data: CustomData
    data_processing_options: list[str] = Field(default_factory=list)
    data_processing_options_country: int | None = None
    data_processing_options_state: int | None = None

    @field_validator("event_time")
    @classmethod
    def validate_event_time(cls, v: int) -> int:
        """Validate event_time is within Meta's 62-day limit for offline events.

        Meta Conversions API only accepts offline events within the past 62 days
        and does not accept future timestamps.

        Args:
            v: Unix timestamp in seconds.

        Returns:
            Validated timestamp.

        Raises:
            ValueError: If timestamp is in future or more than 62 days old.

        """
        now = int(time.time())
        max_age_seconds = 62 * 24 * 60 * 60  # 62 days

        if v > now:
            msg = "event_time cannot be in the future"
            raise ValueError(msg)

        if v < (now - max_age_seconds):
            msg = "event_time cannot be more than 62 days in the past"
            raise ValueError(msg)

        return v


class MetaEventBatch(BaseModel):
    """Batch of events for Meta Conversions API submission.

    Meta's API accepts up to 1000 events per request.

    Attributes:
        data: List of MetaEvent instances.

    """

    data: list[MetaEvent]
