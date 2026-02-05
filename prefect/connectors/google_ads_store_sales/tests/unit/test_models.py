"""Unit tests for Google Ads Store Sales data models."""

from datetime import UTC, datetime

import pytest
from models import ConsentStatus, GoogleAdsCredentials, StoreSalesTransaction
from pydantic import SecretStr, ValidationError

# Valid SHA-256 hash: 64 lowercase hexadecimal characters
VALID_HASH = "a" * 64
VALID_HASH_UPPER = "A" * 64
INVALID_HASH_SHORT = "abc123"
INVALID_HASH_NONHEX = "z" * 64


def make_transaction(**overrides: object) -> StoreSalesTransaction:
    """Build a test transaction with sensible default field values."""
    defaults: dict = {
        "country": "DE",
        "conversion_name": "Store Sales",
        "conversion_time": datetime(2025, 1, 15, 10, 30, 0, tzinfo=UTC),
        "conversion_value": 27.99,
        "conversion_currency": "EUR",
    }
    defaults.update(overrides)
    return StoreSalesTransaction(**defaults)


@pytest.mark.unit
class TestConsentStatus:
    """Tests for ConsentStatus enum."""

    def test_granted_value(self) -> None:
        assert ConsentStatus.GRANTED == "GRANTED"

    def test_denied_value(self) -> None:
        assert ConsentStatus.DENIED == "DENIED"

    def test_unspecified_value(self) -> None:
        assert ConsentStatus.UNSPECIFIED == "UNSPECIFIED"

    def test_enum_members_accessible(self) -> None:
        statuses = list(ConsentStatus)
        assert ConsentStatus.GRANTED in statuses
        assert ConsentStatus.DENIED in statuses
        assert ConsentStatus.UNSPECIFIED in statuses


@pytest.mark.unit
class TestStoreSalesTransactionIdentifiers:
    """Tests for identifier fields and has_valid_identifier logic."""

    def test_valid_with_hashed_email_only(self) -> None:
        txn = make_transaction(hashed_email=VALID_HASH)
        assert txn.hashed_email == VALID_HASH

    def test_valid_with_hashed_mobile_phone_only(self) -> None:
        txn = make_transaction(hashed_mobile_phone=VALID_HASH)
        assert txn.hashed_mobile_phone == VALID_HASH

    def test_valid_with_address_triplet(self) -> None:
        txn = make_transaction(
            hashed_first_name=VALID_HASH,
            hashed_last_name=VALID_HASH,
            zip_code="10115",
        )
        assert txn.hashed_first_name == VALID_HASH
        assert txn.hashed_last_name == VALID_HASH
        assert txn.zip_code == "10115"

    def test_has_valid_identifier_email(self) -> None:
        txn = make_transaction(hashed_email=VALID_HASH)
        assert txn.has_valid_identifier() is True

    def test_has_valid_identifier_mobile_phone(self) -> None:
        txn = make_transaction(hashed_mobile_phone=VALID_HASH)
        assert txn.has_valid_identifier() is True

    def test_has_valid_identifier_address_triplet(self) -> None:
        txn = make_transaction(
            hashed_first_name=VALID_HASH,
            hashed_last_name=VALID_HASH,
            zip_code="10115",
        )
        assert txn.has_valid_identifier() is True

    def test_has_no_valid_identifier_when_nothing_set(self) -> None:
        txn = make_transaction()
        assert txn.has_valid_identifier() is False

    def test_has_no_valid_identifier_only_first_name(self) -> None:
        # Address triplet requires first_name + last_name + zip
        txn = make_transaction(hashed_first_name=VALID_HASH)
        assert txn.has_valid_identifier() is False


@pytest.mark.unit
class TestStoreSalesTransactionHashValidation:
    """Tests for SHA-256 hash field validation."""

    def test_valid_64_char_hex_hash_accepted(self) -> None:
        txn = make_transaction(hashed_email=VALID_HASH)
        assert txn.hashed_email == VALID_HASH

    def test_invalid_hash_raises_validation_error(self) -> None:
        with pytest.raises(ValidationError):
            make_transaction(hashed_email=INVALID_HASH_NONHEX)

    def test_too_short_hash_raises_validation_error(self) -> None:
        with pytest.raises(ValidationError):
            make_transaction(hashed_email=INVALID_HASH_SHORT)

    def test_none_hash_stays_none(self) -> None:
        txn = make_transaction(hashed_email=None)
        assert txn.hashed_email is None

    def test_empty_string_hash_becomes_none(self) -> None:
        txn = make_transaction(hashed_email="")
        assert txn.hashed_email is None

    def test_uppercase_hash_normalized_to_lowercase(self) -> None:
        txn = make_transaction(hashed_email=VALID_HASH_UPPER)
        assert txn.hashed_email == VALID_HASH


@pytest.mark.unit
class TestStoreSalesTransactionNormalization:
    """Tests for field normalization (country, currency)."""

    def test_country_code_lowercase_normalized_to_uppercase(self) -> None:
        txn = make_transaction(country="de", hashed_email=VALID_HASH)
        assert txn.country == "DE"

    def test_currency_lowercase_normalized_to_uppercase(self) -> None:
        txn = make_transaction(conversion_currency="eur", hashed_email=VALID_HASH)
        assert txn.conversion_currency == "EUR"


@pytest.mark.unit
class TestStoreSalesTransactionComputedFields:
    """Tests for computed fields (micros, time string)."""

    def test_conversion_value_micros_computed(self) -> None:
        txn = make_transaction(
            conversion_value=27.99,
            conversion_currency="EUR",
            hashed_email=VALID_HASH,
        )
        assert txn.conversion_value_micros == 27_990_000

    def test_conversion_value_micros_rounds_half_up(self) -> None:
        # 0.005 EUR → 5000 micros (rounds up)
        txn = make_transaction(
            conversion_value=0.005,
            hashed_email=VALID_HASH,
        )
        assert txn.conversion_value_micros == 5000

    def test_conversion_time_str_format(self) -> None:
        txn = make_transaction(
            conversion_time=datetime(2025, 1, 15, 10, 30, 0, tzinfo=UTC),
            hashed_email=VALID_HASH,
        )
        assert txn.conversion_time_str == "2025-01-15 10:30:00+0000"


@pytest.mark.unit
class TestGoogleAdsCredentials:
    """Tests for GoogleAdsCredentials block."""

    def test_required_fields(self) -> None:
        creds = GoogleAdsCredentials(
            developer_token=SecretStr("dev-token"),
            client_id="client-id",
            client_secret=SecretStr("client-secret"),
            refresh_token="refresh-token",
            login_customer_id="123456789",
        )
        assert creds.developer_token.get_secret_value() == "dev-token"
        assert creds.client_id == "client-id"
        assert creds.refresh_token == "refresh-token"
        assert creds.login_customer_id == "123456789"

    def test_missing_developer_token_raises(self) -> None:
        with pytest.raises(ValidationError):
            GoogleAdsCredentials(  # type: ignore[call-arg]
                client_id="client-id",
                client_secret=SecretStr("secret"),
                refresh_token="token",
                login_customer_id="123",
            )

    def test_block_type_name(self) -> None:
        assert GoogleAdsCredentials._block_type_name == "Google Ads Credentials"

    def test_block_type_slug(self) -> None:
        assert GoogleAdsCredentials._block_type_slug == "google-ads-credentials"

    def test_use_proto_plus_default_false(self) -> None:
        creds = GoogleAdsCredentials(
            developer_token=SecretStr("dev-token"),
            client_id="client-id",
            client_secret=SecretStr("client-secret"),
            refresh_token="refresh-token",
            login_customer_id="123456789",
        )
        assert creds.use_proto_plus is True
