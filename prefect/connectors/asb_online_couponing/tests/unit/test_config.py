"""Unit tests for the AsbOnlineCouponing connector configuration models."""

import pytest
from config import AsbOnlineCouponingConfig, ServiceBusSource, SnowflakeDestination


@pytest.mark.unit
class TestServiceBusSource:
    """Tests for ServiceBusSource dataclass."""

    def test_required_fields_construction(self):
        """ServiceBusSource requires connection_string_block_name and topic_name."""
        source = ServiceBusSource(
            connection_string_block_name="asb-oc-datalake-coupon-dev",
            topic_name="oc-datalake-coupon",
        )

        assert source.connection_string_block_name == "asb-oc-datalake-coupon-dev"
        assert source.topic_name == "oc-datalake-coupon"

    def test_default_values(self):
        """ServiceBusSource default values match expected settings."""
        source = ServiceBusSource(
            connection_string_block_name="asb-block",
            topic_name="some-topic",
        )

        assert source.subscription_name == "datahub-peng-dif"
        assert source.max_message_count == 10000
        assert source.max_wait_time == 30
        assert source.prefetch_count == 0
        assert source.max_lock_renewal_duration == 300

    def test_custom_values_override_defaults(self):
        """Custom values can override all defaults."""
        source = ServiceBusSource(
            connection_string_block_name="my-block",
            topic_name="my-topic",
            subscription_name="my-subscription",
            max_message_count=50,
            max_wait_time=10,
            prefetch_count=10,
            max_lock_renewal_duration=600,
        )

        assert source.subscription_name == "my-subscription"
        assert source.max_message_count == 50
        assert source.max_wait_time == 10
        assert source.prefetch_count == 10
        assert source.max_lock_renewal_duration == 600


@pytest.mark.unit
class TestAsbOnlineCouponingConfig:
    """Tests for AsbOnlineCouponingConfig Pydantic model."""

    def _make_service_bus_config(self, **kwargs: object) -> ServiceBusSource:
        defaults = {
            "connection_string_block_name": "asb-oc-datalake-coupon-dev",
            "topic_name": "oc-datalake-coupon",
        }
        defaults.update(kwargs)
        return ServiceBusSource(**defaults)

    def _make_snowflake_config(self, **kwargs: object) -> SnowflakeDestination:
        defaults = {
            "snowflake_block_name": "snowflake-asb-online-couponing-connector-dev",
            "schema_contract": {
                "tables": "evolve",
                "columns": "evolve",
                "data_type": "evolve",
            },
            "write_disposition": "merge",
        }
        defaults.update(kwargs)
        return SnowflakeDestination(**defaults)

    def test_valid_construction(self):
        """Config constructs successfully with required fields."""
        config = AsbOnlineCouponingConfig(
            dataset_name="asb_online_couponing",
            table_name="oc_datalake_coupon",
            env="DEV",
            service_bus_config=self._make_service_bus_config(),
            snowflake_config=self._make_snowflake_config(),
        )

        assert config.dataset_name == "asb_online_couponing"
        assert config.table_name == "oc_datalake_coupon"
        assert config.env == "DEV"

    def test_default_optional_fields(self):
        """Optional config fields have correct defaults."""
        config = AsbOnlineCouponingConfig(
            dataset_name="asb_online_couponing",
            table_name="oc_datalake_coupon",
            env="DEV",
            service_bus_config=self._make_service_bus_config(),
            snowflake_config=self._make_snowflake_config(),
        )

        assert config.refresh_mode is None
        assert config.dev_mode is False
        assert config.integration_test_mode is False
        assert config.max_messages is None

    def test_env_values(self):
        """All valid environment values are accepted."""
        for env in ("DEV", "QA", "PROD"):
            config = AsbOnlineCouponingConfig(
                dataset_name="asb_online_couponing",
                table_name="oc_datalake_coupon",
                env=env,
                service_bus_config=self._make_service_bus_config(),
                snowflake_config=self._make_snowflake_config(),
            )
            assert config.env == env

    def test_max_messages_can_be_set(self):
        """max_messages can be set for integration test mode."""
        config = AsbOnlineCouponingConfig(
            dataset_name="asb_online_couponing",
            table_name="oc_datalake_coupon",
            env="DEV",
            service_bus_config=self._make_service_bus_config(),
            snowflake_config=self._make_snowflake_config(),
            max_messages=100,
        )

        assert config.max_messages == 100

    def test_complete_messages_defaults_true_for_prod(self):
        """complete_messages_after_load defaults to True when env is PROD."""
        config = AsbOnlineCouponingConfig(
            dataset_name="asb_online_couponing",
            table_name="oc_datalake_coupon",
            env="PROD",
            service_bus_config=self._make_service_bus_config(),
            snowflake_config=self._make_snowflake_config(),
        )
        assert config.complete_messages_after_load is True

    def test_complete_messages_defaults_false_for_dev(self):
        """complete_messages_after_load defaults to False when env is DEV."""
        config = AsbOnlineCouponingConfig(
            dataset_name="asb_online_couponing",
            table_name="oc_datalake_coupon",
            env="DEV",
            service_bus_config=self._make_service_bus_config(),
            snowflake_config=self._make_snowflake_config(),
        )
        assert config.complete_messages_after_load is False

    def test_complete_messages_defaults_false_for_qa(self):
        """complete_messages_after_load defaults to False when env is QA."""
        config = AsbOnlineCouponingConfig(
            dataset_name="asb_online_couponing",
            table_name="oc_datalake_coupon",
            env="QA",
            service_bus_config=self._make_service_bus_config(),
            snowflake_config=self._make_snowflake_config(),
        )
        assert config.complete_messages_after_load is False

    def test_complete_messages_explicit_override(self):
        """Explicit complete_messages_after_load=True is respected even in QA."""
        config = AsbOnlineCouponingConfig(
            dataset_name="asb_online_couponing",
            table_name="oc_datalake_coupon",
            env="QA",
            complete_messages_after_load=True,
            service_bus_config=self._make_service_bus_config(),
            snowflake_config=self._make_snowflake_config(),
        )
        assert config.complete_messages_after_load is True

    def test_complete_messages_explicit_false_in_prod(self):
        """Explicit complete_messages_after_load=False is respected even in PROD."""
        config = AsbOnlineCouponingConfig(
            dataset_name="asb_online_couponing",
            table_name="oc_datalake_coupon",
            env="PROD",
            complete_messages_after_load=False,
            service_bus_config=self._make_service_bus_config(),
            snowflake_config=self._make_snowflake_config(),
        )
        assert config.complete_messages_after_load is False
