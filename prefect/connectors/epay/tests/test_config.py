"""Unit tests for EpayConfig and SnowflakeDestination."""

import pytest
from config import EpayConfig, SnowflakeDestination

_DEFAULT_PORT = 22
_DEFAULT_CONNECT_TIMEOUT = 30


@pytest.fixture
def snowflake_dest() -> SnowflakeDestination:
    """Return a minimal SnowflakeDestination for testing."""
    return SnowflakeDestination(snowflake_destination_block="test-block")


@pytest.fixture
def dev_config(snowflake_dest: SnowflakeDestination) -> EpayConfig:
    """Return a DEV EpayConfig with no country set."""
    return EpayConfig(env="DEV", snowflake_config=snowflake_dest)


@pytest.mark.unit
class TestEpayConfigDefaults:
    """Verify all documented default field values are correct."""

    def test_default_path(self, dev_config: EpayConfig) -> None:
        """Default path is /public/out."""
        assert dev_config.path == "/public/out"

    def test_default_port(self, dev_config: EpayConfig) -> None:
        """Default SFTP port is 22."""
        assert dev_config.port == _DEFAULT_PORT

    def test_default_connect_timeout(self, dev_config: EpayConfig) -> None:
        """Default connection timeout is 30 seconds."""
        assert dev_config.connect_timeout == _DEFAULT_CONNECT_TIMEOUT

    def test_default_pipeline_name(self, dev_config: EpayConfig) -> None:
        """Default pipeline name is 'epay' when no country is set."""
        assert dev_config.pipeline_name == "epay"

    def test_default_dataset_name(self, dev_config: EpayConfig) -> None:
        """Default dataset name is 'epay' when no country is set."""
        assert dev_config.dataset_name == "epay"

    def test_default_write_disposition(self, dev_config: EpayConfig) -> None:
        """Default write disposition is 'append'."""
        assert dev_config.write_disposition == "append"

    def test_default_dev_mode_is_false(self, dev_config: EpayConfig) -> None:
        """Default dev_mode is False."""
        assert dev_config.dev_mode is False

    def test_default_sample_size_is_none(self, dev_config: EpayConfig) -> None:
        """Default sample_size is None."""
        assert dev_config.sample_size is None


@pytest.mark.unit
class TestEpayConfigCountryDerivedNames:
    """Verify that pipeline_name and dataset_name are derived from country."""

    def test_pipeline_name_derived_from_country(
        self,
        snowflake_dest: SnowflakeDestination,
    ) -> None:
        """Derive pipeline_name from country when not explicitly set."""
        config = EpayConfig(env="PROD", country="DE", snowflake_config=snowflake_dest)
        assert config.pipeline_name == "epay_de"

    def test_dataset_name_is_always_epay(
        self,
        snowflake_dest: SnowflakeDestination,
    ) -> None:
        """dataset_name stays 'epay' regardless of country (single shared schema)."""
        config = EpayConfig(env="PROD", country="CH", snowflake_config=snowflake_dest)
        assert config.dataset_name == "epay"

    def test_country_code_lowercased_in_pipeline_name(
        self,
        snowflake_dest: SnowflakeDestination,
    ) -> None:
        """Lowercase the country code when building the pipeline name."""
        config = EpayConfig(env="PROD", country="AT", snowflake_config=snowflake_dest)
        assert "at" in config.pipeline_name
        assert config.dataset_name == "epay"

    def test_explicit_pipeline_name_not_overridden_by_country(
        self,
        snowflake_dest: SnowflakeDestination,
    ) -> None:
        """Keep an explicitly set pipeline_name when country is also provided."""
        config = EpayConfig(
            env="PROD",
            country="DE",
            pipeline_name="custom_pipeline",
            snowflake_config=snowflake_dest,
        )
        assert config.pipeline_name == "custom_pipeline"

    def test_explicit_dataset_name_not_overridden_by_country(
        self,
        snowflake_dest: SnowflakeDestination,
    ) -> None:
        """Keep an explicitly set dataset_name when country is also provided."""
        config = EpayConfig(
            env="PROD",
            country="DE",
            dataset_name="custom_dataset",
            snowflake_config=snowflake_dest,
        )
        assert config.dataset_name == "custom_dataset"

    def test_no_country_keeps_default_names(
        self,
        snowflake_dest: SnowflakeDestination,
    ) -> None:
        """Keep default 'epay' names when no country is provided."""
        config = EpayConfig(env="PROD", snowflake_config=snowflake_dest)
        assert config.pipeline_name == "epay"
        assert config.dataset_name == "epay"


@pytest.mark.unit
class TestEpayConfigIsProdEnv:
    """Verify the is_prod_env property reflects the env value."""

    def test_prod_returns_true(self, snowflake_dest: SnowflakeDestination) -> None:
        """Return True for PROD environment."""
        config = EpayConfig(env="PROD", snowflake_config=snowflake_dest)
        assert config.is_prod_env is True

    def test_dev_returns_false(self, dev_config: EpayConfig) -> None:
        """Return False for DEV environment."""
        assert dev_config.is_prod_env is False

    def test_qa_returns_false(self, snowflake_dest: SnowflakeDestination) -> None:
        """Return False for QA environment."""
        config = EpayConfig(env="QA", snowflake_config=snowflake_dest)
        assert config.is_prod_env is False
