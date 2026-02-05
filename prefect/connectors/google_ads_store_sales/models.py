"""Data models for Google Ads Store Sales connector.

This module provides Pydantic models for validating and transforming store sales
transaction data from Snowflake before uploading to the Google Ads API.
It also defines the Google Ads API credentials block.

Note:
    PII fields (email, first_name, last_name, phone numbers) are already
    SHA-256 hashed in the Snowflake source table. This module validates
    that they are valid hash formats and passes them through directly.

Example:
    Validating a transaction from Snowflake:

    ```python
    from models import StoreSalesTransaction, ConsentStatus

    transaction = StoreSalesTransaction(
        hashed_email="758bf209281339fc8ce24d57c46dffeb82c213429444534f157a37a56564b46f",
        country="DE",
        conversion_name="Store sales",
        conversion_time=datetime.now(tz=timezone.utc),
        conversion_value=27.99,
        conversion_currency="EUR",
        ad_personalization=ConsentStatus.GRANTED,
        ad_user_data=ConsentStatus.GRANTED,
    )
    ```

"""

from __future__ import annotations

import re
from datetime import datetime  # noqa: TC003 - Used at runtime for Pydantic validation
from decimal import ROUND_HALF_UP, Decimal
from enum import Enum
from typing import Self

from pydantic import BaseModel, Field, SecretStr, field_validator, model_validator

from prefect.blocks.core import Block

# SHA-256 hash pattern: 64 hexadecimal characters (lowercase)
SHA256_HEX_LENGTH = 64  # 256 bits / 4 bits per hex character
SHA256_PATTERN = re.compile(rf"^[a-f0-9]{{{SHA256_HEX_LENGTH}}}$")


class ConsentStatus(str, Enum):
    """Google Ads consent status mapping.

    Maps user consent preferences to Google Ads API consent status values.

    Attributes:
        GRANTED: User has granted consent.
        DENIED: User has denied consent.
        UNSPECIFIED: Consent status is unknown or not provided.

    """

    GRANTED = "GRANTED"
    DENIED = "DENIED"
    UNSPECIFIED = "UNSPECIFIED"


class StoreSalesTransaction(BaseModel):
    """Validated store sales transaction for Google Ads API.

    This model validates raw Snowflake data and transforms it to match
    Google Ads API requirements. It includes validation for SHA-256 hashed
    PII fields, country codes, currency codes, and transaction attributes.

    Note:
        PII fields (email, first_name, last_name, phone numbers) are already
        SHA-256 hashed in the Snowflake source table. This model validates
        they are valid hash formats and passes them through directly.

    Attributes:
        hashed_email: SHA-256 hashed email address (64 hex chars).
        hashed_first_name: SHA-256 hashed first name (64 hex chars).
        hashed_last_name: SHA-256 hashed last name (64 hex chars).
        hashed_mobile_phone: SHA-256 hashed mobile phone number (64 hex chars).
        hashed_residential_phone: SHA-256 hashed residential phone (64 hex chars).
        city: City name (not hashed).
        country: ISO 3166-1 alpha-2 country code.
        zip_code: Postal/ZIP code (not hashed).
        conversion_name: Name of the conversion action in Google Ads.
        conversion_time: UTC timestamp when the conversion occurred.
        conversion_value: Monetary value of the conversion.
        conversion_currency: ISO 4217 currency code.
        ad_personalization: User consent for ad personalization.
        ad_user_data: User consent for user data processing.

    """

    # PII fields (already SHA-256 hashed in Snowflake)
    hashed_email: str | None = Field(
        default=None,
        description="SHA-256 hashed email address",
    )
    hashed_first_name: str | None = Field(
        default=None,
        description="SHA-256 hashed first name",
    )
    hashed_last_name: str | None = Field(
        default=None,
        description="SHA-256 hashed last name",
    )
    hashed_mobile_phone: str | None = Field(
        default=None,
        description="SHA-256 hashed mobile phone number",
    )
    hashed_residential_phone: str | None = Field(
        default=None,
        description="SHA-256 hashed residential phone number",
    )

    # Address fields (not hashed)
    city: str | None = Field(
        default=None,
        description="City name",
    )
    country: str = Field(
        ...,
        min_length=2,
        max_length=2,
        description="ISO 3166-1 alpha-2 country code",
    )
    zip_code: str | None = Field(
        default=None,
        description="Postal/ZIP code",
    )

    # Transaction fields
    conversion_name: str = Field(
        ...,
        description="Conversion action name in Google Ads",
    )
    conversion_time: datetime = Field(
        ...,
        description="UTC timestamp of the conversion",
    )
    conversion_value: float = Field(
        ...,
        gt=0,
        description="Monetary value of the conversion (must be > 0)",
    )
    conversion_currency: str = Field(
        ...,
        min_length=3,
        max_length=3,
        description="ISO 4217 currency code",
    )

    # Consent fields
    ad_personalization: ConsentStatus = Field(
        default=ConsentStatus.UNSPECIFIED,
        description="User consent for ad personalization",
    )
    ad_user_data: ConsentStatus = Field(
        default=ConsentStatus.UNSPECIFIED,
        description="User consent for user data processing",
    )

    # Computed fields (excluded from serialization)
    conversion_value_micros: int = Field(
        default=0,
        exclude=True,
        description="Conversion value in micros (value * 1_000_000)",
    )
    conversion_time_str: str = Field(
        default="",
        exclude=True,
        description="Formatted conversion time for Google Ads API",
    )

    @field_validator(
        "hashed_email",
        "hashed_first_name",
        "hashed_last_name",
        "hashed_mobile_phone",
        "hashed_residential_phone",
        mode="before",
    )
    @classmethod
    def validate_hash_format(cls, value: str | None) -> str | None:
        """Validate that PII fields are valid SHA-256 hashes.

        Args:
            value: The hash value to validate.

        Returns:
            Lowercase hash value if valid, None if empty.

        Raises:
            ValueError: If the value is not a valid SHA-256 hash format.

        """
        if value is None or value == "":
            return None
        if not SHA256_PATTERN.match(value.lower()):
            msg = f"Invalid SHA-256 hash format: {value[:20]}..."
            raise ValueError(msg)
        return value.lower()  # Ensure lowercase for consistency

    @field_validator("country")
    @classmethod
    def validate_country(cls, value: str) -> str:
        """Validate and normalize ISO country code to uppercase.

        Args:
            value: The country code to validate.

        Returns:
            Uppercase country code.

        """
        return value.upper()

    @field_validator("conversion_currency")
    @classmethod
    def validate_currency(cls, value: str) -> str:
        """Validate and normalize ISO 4217 currency code to uppercase.

        Args:
            value: The currency code to validate.

        Returns:
            Uppercase currency code.

        """
        return value.upper()

    @model_validator(mode="after")
    def compute_derived_fields(self) -> Self:
        """Compute micros value and formatted timestamp.

        Converts the conversion value to micros (multiplied by 1,000,000)
        and formats the conversion time as required by the Google Ads API.

        Returns:
            Self with computed fields populated.

        """
        # Convert value to micros using Decimal to avoid floating point precision loss
        decimal_value = Decimal(str(self.conversion_value))
        self.conversion_value_micros = int(
            (decimal_value * 1_000_000).to_integral_value(ROUND_HALF_UP),
        )

        # Format conversion time for Google Ads API (yyyy-mm-dd hh:mm:ss+|-hh:mm)
        self.conversion_time_str = self.conversion_time.strftime("%Y-%m-%d %H:%M:%S%z")

        return self

    def has_valid_identifier(self) -> bool:
        """Check if transaction has at least one valid identifier.

        Google Ads requires at least one of:
        - Hashed email
        - Hashed phone number (mobile or residential)
        - Hashed first name + last name + postal code

        Returns:
            True if at least one valid identifier combination exists.

        """
        return any(
            [
                self.hashed_email,
                self.hashed_mobile_phone,
                self.hashed_residential_phone,
                (self.hashed_first_name and self.hashed_last_name and self.zip_code),
            ],
        )


class GoogleAdsCredentials(Block):
    """Google Ads API credentials block.

    Stores OAuth2 credentials and configuration for Google Ads API access.

    Attributes:
        developer_token: Google Ads API developer token (sensitive).
        client_id: OAuth2 client ID from Google Cloud Console.
        client_secret: OAuth2 client secret (sensitive).
        refresh_token: OAuth2 refresh token for offline access.
        login_customer_id: Manager Account (MCC) customer ID.
        use_proto_plus: Whether to use proto-plus messages (default: False).

    """

    _block_type_name = "Google Ads Credentials"
    _block_type_slug = "google-ads-credentials"
    _logo_url = (
        "https://upload.wikimedia.org/wikipedia/commons/c/c7/Google_Ads_logo.svg"
    )

    developer_token: SecretStr = Field(
        ...,
        title="Developer Token",
        description="Google Ads API developer token from Google Ads API Center",
    )
    client_id: str = Field(
        ...,
        title="Client ID",
        description="OAuth2 Client ID from Google Cloud Console",
    )
    client_secret: SecretStr = Field(
        ...,
        title="Client Secret",
        description="OAuth2 Client Secret from Google Cloud Console",
    )
    refresh_token: str = Field(
        ...,
        title="Refresh Token",
        description="OAuth2 Refresh Token generated via OAuth2 flow",
    )
    login_customer_id: str = Field(
        ...,
        title="Login Customer ID",
        description="Manager Account (MCC) customer ID for API calls (10 digits)",
    )
    use_proto_plus: bool = Field(
        default=True,
        title="Use Proto Plus",
        description="Whether to use proto-plus messages (legacy format)",
    )
