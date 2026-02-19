"""Unit tests for Meta Store Sales Pydantic models."""

from __future__ import annotations

import hashlib
import time

import pytest
from models import (
    ContentItem,
    CustomData,
    MetaEvent,
    MetaEventBatch,
    StoreData,
    UserData,
)
from pydantic import ValidationError


@pytest.mark.unit
class TestStoreData:
    """Test StoreData model."""

    def test_valid_store_data(self) -> None:
        """Test creating StoreData with valid store_code."""
        store = StoreData(store_code="STORE_001")

        assert store.store_code == "STORE_001"

    def test_store_data_serialization(self) -> None:
        """Test StoreData serializes to dict correctly."""
        store = StoreData(store_code="STORE_001")
        data = store.model_dump()

        assert data == {"store_code": "STORE_001"}


@pytest.mark.unit
class TestContentItem:
    """Test ContentItem model."""

    def test_valid_content_item_with_brand(self) -> None:
        """Test creating ContentItem with all fields."""
        item = ContentItem(
            id="PROD_123",
            quantity=2,
            item_price=49.99,
            brand="TestBrand",
        )

        assert item.id == "PROD_123"
        assert item.quantity == 2
        assert item.item_price == 49.99
        assert item.brand == "TestBrand"

    def test_valid_content_item_without_brand(self) -> None:
        """Test creating ContentItem without optional brand."""
        item = ContentItem(
            id="PROD_456",
            quantity=1,
            item_price=99.99,
        )

        assert item.id == "PROD_456"
        assert item.quantity == 1
        assert item.item_price == 99.99
        assert item.brand is None

    def test_content_item_serialization(self) -> None:
        """Test ContentItem serializes to dict correctly."""
        item = ContentItem(
            id="PROD_789",
            quantity=3,
            item_price=25.50,
            brand="BrandX",
        )
        data = item.model_dump()

        assert data == {
            "id": "PROD_789",
            "quantity": 3,
            "item_price": 25.50,
            "brand": "BrandX",
        }


@pytest.mark.unit
class TestUserData:
    """Test UserData model."""

    def test_valid_user_data_with_email(self) -> None:
        """Test creating UserData with email identifier."""
        user = UserData(em=["hashed_email_123"])

        assert user.em == ["hashed_email_123"]
        assert user.ph is None
        assert user.external_id is None

    def test_valid_user_data_with_phone(self) -> None:
        """Test creating UserData with phone identifier."""
        user = UserData(ph=["hashed_phone_456"])

        assert user.ph == ["hashed_phone_456"]
        assert user.em is None
        assert user.external_id is None

    def test_valid_user_data_with_external_id(self) -> None:
        """Test creating UserData with external_id identifier."""
        user = UserData(external_id=["ext_id_789"])

        assert user.external_id == ["ext_id_789"]
        assert user.em is None
        assert user.ph is None

    def test_valid_user_data_with_all_identifiers(self) -> None:
        """Test creating UserData with all identifier types."""
        user = UserData(
            em=["hashed_email"],
            ph=["hashed_phone"],
            external_id=["ext_id"],
            ln="hashed_lastname",
            fn="hashed_firstname",
            ct="hashed_city",
            st="hashed_state",
            zp="hashed_zip",
            country="hashed_country",
        )

        assert user.em == ["hashed_email"]
        assert user.ph == ["hashed_phone"]
        assert user.external_id == ["ext_id"]
        assert user.ln == "hashed_lastname"
        assert user.fn == "hashed_firstname"
        assert user.ct == "hashed_city"
        assert user.st == "hashed_state"
        assert user.zp == "hashed_zip"
        # Country is hashed to SHA256 by UserData validator
        assert (
            user.country
            == "600b19c6ec5dfa44e2f05230f7da335b8585d9a117855cffe7a8ab2c48c498cd"
        )

    def test_user_data_serialization(self) -> None:
        """Test UserData serializes to dict correctly."""
        user = UserData(
            em=["hashed_email"],
            ph=["hashed_phone"],
            ln="hashed_lastname",
        )
        data = user.model_dump(exclude_none=True)

        assert data == {
            "em": ["hashed_email"],
            "ph": ["hashed_phone"],
            "ln": "hashed_lastname",
        }

    def test_user_data_country_hashing(self) -> None:
        """Test UserData automatically hashes country field."""
        user = UserData(em=["test@example.com"], country="USA")

        # "usa" (lowercase) → SHA256 hash
        actual_hash = hashlib.sha256(b"usa").hexdigest()

        assert user.country == actual_hash

    def test_user_data_country_none(self) -> None:
        """Test UserData country field handles None gracefully."""
        user = UserData(em=["test@example.com"], country=None)

        assert user.country is None

    def test_user_data_country_case_insensitive(self) -> None:
        """Test UserData country field is normalized to lowercase before hashing."""
        expected_hash = hashlib.sha256(b"gb").hexdigest()

        user_upper = UserData(em=["test@example.com"], country="GB")
        user_lower = UserData(em=["test@example.com"], country="gb")
        user_mixed = UserData(em=["test@example.com"], country="Gb")

        # All should produce the same hash
        assert user_upper.country == expected_hash
        assert user_lower.country == expected_hash
        assert user_mixed.country == expected_hash

    def test_user_data_baseline_requirements_no_identifiers(self) -> None:
        """Test UserData rejects missing all customer identifiers."""
        with pytest.raises(
            ValidationError,
            match="At least one strong customer identifier.*is required",
        ):
            UserData()

    def test_user_data_baseline_requirements_only_weak_identifiers(self) -> None:
        """Test UserData rejects weak identifier combinations only (geographic data)."""
        # Only geographic data without strong identifier should fail
        with pytest.raises(
            ValidationError,
            match="At least one strong customer identifier.*is required",
        ):
            UserData(
                ct="hashed_city",
                st="hashed_state",
                country="hashed_country",
                zp="hashed_zip",
            )

        # Only name data without strong identifier should fail
        with pytest.raises(
            ValidationError,
            match="At least one strong customer identifier.*is required",
        ):
            UserData(fn="hashed_firstname", ln="hashed_lastname")

    def test_user_data_baseline_requirements_with_email(self) -> None:
        """Test UserData passes validation with email as strong identifier."""
        user = UserData(
            em=["hashed_email"],
            ct="hashed_city",
            country="hashed_country",
        )

        assert user.em == ["hashed_email"]
        assert user.ct == "hashed_city"

    def test_user_data_baseline_requirements_with_phone(self) -> None:
        """Test UserData passes validation with phone as strong identifier."""
        user = UserData(
            ph=["hashed_phone"],
            fn="hashed_firstname",
            ln="hashed_lastname",
        )

        assert user.ph == ["hashed_phone"]
        assert user.fn == "hashed_firstname"
        assert user.ln == "hashed_lastname"

    def test_user_data_baseline_requirements_with_external_id(self) -> None:
        """Test UserData passes validation with external_id as strong identifier."""
        user = UserData(
            external_id=["ext_id_123"],
            st="hashed_state",
            zp="hashed_zip",
        )

        assert user.external_id == ["ext_id_123"]
        assert user.st == "hashed_state"
        assert user.zp == "hashed_zip"


@pytest.mark.unit
class TestCustomData:
    """Test CustomData model."""

    def test_valid_custom_data_minimal(self) -> None:
        """Test creating CustomData with minimal required fields."""
        custom = CustomData(
            value=99.99,
            currency="USD",
        )

        assert custom.value == 99.99
        assert custom.currency == "USD"
        assert custom.order_id is None
        assert custom.store_data is None
        assert custom.contents is None

    def test_valid_custom_data_complete(self) -> None:
        """Test creating CustomData with all fields."""
        custom = CustomData(
            value=149.97,
            currency="EUR",
            order_id="ORDER_12345",
            store_data=StoreData(store_code="STORE_001"),
            contents=[
                ContentItem(id="PROD_1", quantity=2, item_price=49.99),
                ContentItem(id="PROD_2", quantity=1, item_price=49.99),
            ],
        )

        assert custom.value == 149.97
        assert custom.currency == "EUR"
        assert custom.order_id == "ORDER_12345"
        assert custom.store_data.store_code == "STORE_001"
        assert len(custom.contents) == 2

    def test_custom_data_valid_currency_codes(self) -> None:
        """Test CustomData accepts valid ISO 4217 currency codes."""
        valid_currencies = ["USD", "EUR", "GBP", "JPY", "CAD"]

        for currency in valid_currencies:
            custom = CustomData(value=100.0, currency=currency)
            assert custom.currency == currency

    def test_custom_data_invalid_currency_lowercase(self) -> None:
        """Test CustomData rejects lowercase currency code."""
        with pytest.raises(
            ValidationError,
            match="Currency must be 3-letter uppercase ISO 4217 code",
        ):
            CustomData(value=100.0, currency="usd")

    def test_custom_data_invalid_currency_wrong_length(self) -> None:
        """Test CustomData rejects currency code with wrong length."""
        with pytest.raises(
            ValidationError,
            match="Currency must be 3-letter uppercase ISO 4217 code",
        ):
            CustomData(value=100.0, currency="US")

        with pytest.raises(
            ValidationError,
            match="Currency must be 3-letter uppercase ISO 4217 code",
        ):
            CustomData(value=100.0, currency="USDD")

    def test_custom_data_invalid_currency_mixed_case(self) -> None:
        """Test CustomData rejects mixed case currency code."""
        with pytest.raises(
            ValidationError,
            match="Currency must be 3-letter uppercase ISO 4217 code",
        ):
            CustomData(value=100.0, currency="Usd")

    def test_custom_data_serialization(self) -> None:
        """Test CustomData serializes to dict correctly."""
        custom = CustomData(
            value=99.99,
            currency="USD",
            order_id="ORDER_123",
        )
        data = custom.model_dump(exclude_none=True)

        assert data == {
            "value": 99.99,
            "currency": "USD",
            "order_id": "ORDER_123",
        }


@pytest.mark.unit
class TestMetaEvent:
    """Test MetaEvent model."""

    def test_valid_meta_event_minimal(self) -> None:
        """Test creating MetaEvent with minimal required fields."""
        now = int(time.time())
        event = MetaEvent(
            event_name="Purchase",
            event_time=now,
            user_data=UserData(em=["hashed_email"]),
            custom_data=CustomData(value=99.99, currency="USD"),
        )

        assert event.event_name == "Purchase"
        assert event.event_time == now
        assert event.action_source == "physical_store"
        assert event.event_id is None
        assert event.user_data.em == ["hashed_email"]
        assert event.custom_data.value == 99.99

    def test_valid_meta_event_complete(self) -> None:
        """Test creating MetaEvent with all fields."""
        now = int(time.time())
        event = MetaEvent(
            event_name="Purchase",
            event_time=now,
            event_id="event_12345",
            action_source="physical_store",
            user_data=UserData(
                em=["hashed_email"],
                ph=["hashed_phone"],
            ),
            custom_data=CustomData(
                value=99.99,
                currency="USD",
                order_id="ORDER_123",
            ),
            data_processing_options=["LDU"],
            data_processing_options_country=1,
            data_processing_options_state=1000,
        )

        assert event.event_name == "Purchase"
        assert event.event_time == now
        assert event.event_id == "event_12345"
        assert event.action_source == "physical_store"
        assert event.data_processing_options == ["LDU"]
        assert event.data_processing_options_country == 1
        assert event.data_processing_options_state == 1000

    def test_meta_event_action_source_defaults_to_physical_store(self) -> None:
        """Test MetaEvent action_source defaults to physical_store."""
        now = int(time.time())
        event = MetaEvent(
            event_name="Purchase",
            event_time=now,
            user_data=UserData(em=["hashed_email"]),
            custom_data=CustomData(value=99.99, currency="USD"),
        )

        assert event.action_source == "physical_store"

    def test_meta_event_future_timestamp(self) -> None:
        """Test MetaEvent rejects future event_time."""
        future_time = int(time.time()) + 3600  # 1 hour in future

        with pytest.raises(ValidationError, match="event_time cannot be in the future"):
            MetaEvent(
                event_name="Purchase",
                event_time=future_time,
                user_data=UserData(em=["hashed_email"]),
                custom_data=CustomData(value=99.99, currency="USD"),
            )

    def test_meta_event_old_timestamp(self) -> None:
        """Test MetaEvent rejects event_time older than 62 days."""
        old_time = int(time.time()) - (63 * 24 * 60 * 60)  # 63 days ago

        with pytest.raises(
            ValidationError,
            match="event_time cannot be more than 62 days in the past",
        ):
            MetaEvent(
                event_name="Purchase",
                event_time=old_time,
                user_data=UserData(em=["hashed_email"]),
                custom_data=CustomData(value=99.99, currency="USD"),
            )

    def test_meta_event_within_62_days(self) -> None:
        """Test MetaEvent accepts event_time within 62 days."""
        # Test at the boundary (61 days ago should be valid)
        recent_time = int(time.time()) - (61 * 24 * 60 * 60)

        event = MetaEvent(
            event_name="Purchase",
            event_time=recent_time,
            user_data=UserData(em=["hashed_email"]),
            custom_data=CustomData(value=99.99, currency="USD"),
        )

        assert event.event_time == recent_time

    def test_meta_event_data_processing_options_default(self) -> None:
        """Test MetaEvent data_processing_options defaults to empty list."""
        now = int(time.time())
        event = MetaEvent(
            event_name="Purchase",
            event_time=now,
            user_data=UserData(em=["hashed_email"]),
            custom_data=CustomData(value=99.99, currency="USD"),
        )

        assert event.data_processing_options == []

    def test_meta_event_serialization(self) -> None:
        """Test MetaEvent serializes to dict correctly."""
        now = int(time.time())
        event = MetaEvent(
            event_name="Purchase",
            event_time=now,
            event_id="event_123",
            user_data=UserData(em=["hashed_email"]),
            custom_data=CustomData(value=99.99, currency="USD"),
        )
        data = event.model_dump(exclude_none=True)

        assert data["event_name"] == "Purchase"
        assert data["event_time"] == now
        assert data["event_id"] == "event_123"
        assert data["action_source"] == "physical_store"
        assert data["user_data"]["em"] == ["hashed_email"]
        assert data["custom_data"]["value"] == 99.99
        assert data["custom_data"]["currency"] == "USD"
        assert data["data_processing_options"] == []


@pytest.mark.unit
class TestMetaEventBatch:
    """Test MetaEventBatch model."""

    def test_valid_event_batch_single_event(self) -> None:
        """Test creating MetaEventBatch with single event."""
        now = int(time.time())
        batch = MetaEventBatch(
            data=[
                MetaEvent(
                    event_name="Purchase",
                    event_time=now,
                    user_data=UserData(em=["hashed_email"]),
                    custom_data=CustomData(value=99.99, currency="USD"),
                ),
            ],
        )

        assert len(batch.data) == 1
        assert batch.data[0].event_name == "Purchase"

    def test_valid_event_batch_multiple_events(self) -> None:
        """Test creating MetaEventBatch with multiple events."""
        now = int(time.time())
        batch = MetaEventBatch(
            data=[
                MetaEvent(
                    event_name="Purchase",
                    event_time=now,
                    user_data=UserData(em=["hashed_email_1"]),
                    custom_data=CustomData(value=99.99, currency="USD"),
                ),
                MetaEvent(
                    event_name="Purchase",
                    event_time=now,
                    user_data=UserData(em=["hashed_email_2"]),
                    custom_data=CustomData(value=149.99, currency="EUR"),
                ),
            ],
        )

        assert len(batch.data) == 2
        assert batch.data[0].user_data.em == ["hashed_email_1"]
        assert batch.data[1].user_data.em == ["hashed_email_2"]

    def test_event_batch_empty(self) -> None:
        """Test creating empty MetaEventBatch."""
        batch = MetaEventBatch(data=[])

        assert len(batch.data) == 0

    def test_event_batch_serialization(self) -> None:
        """Test MetaEventBatch serializes to dict correctly."""
        now = int(time.time())
        batch = MetaEventBatch(
            data=[
                MetaEvent(
                    event_name="Purchase",
                    event_time=now,
                    user_data=UserData(em=["hashed_email"]),
                    custom_data=CustomData(value=99.99, currency="USD"),
                ),
            ],
        )
        data = batch.model_dump(exclude_none=True)

        assert "data" in data
        assert len(data["data"]) == 1
        assert data["data"][0]["event_name"] == "Purchase"
