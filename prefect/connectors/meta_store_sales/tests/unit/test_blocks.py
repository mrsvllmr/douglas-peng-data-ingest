"""Unit tests for Meta Store Sales Prefect blocks."""

import importlib.util
import os
import sys
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from pydantic import SecretStr

# Get the path to the connector's blocks.py (not the project-level one)
connector_dir = Path(__file__).parents[2]
blocks_path = connector_dir / "blocks.py"

# Mock environment variables and secrets before importing
with (
    patch.dict(
        os.environ,
        {
            "PREFECT_SNOWFLAKE_PRIVATE_KEY": "dummy_key",
            "PREFECT_SNOWFLAKE_PRIVATE_KEY_PASSPHRASE": "dummy_passphrase",
            "META_DATASET_ID_DE": "dataset_de",
            "META_ACCESS_TOKEN_DE": "token_de",
            "META_DATASET_ID_AT": "dataset_at",
            "META_ACCESS_TOKEN_AT": "token_at",
            "META_DATASET_ID_PL": "dataset_pl",
            "META_ACCESS_TOKEN_PL": "token_pl",
        },
    ),
    patch("secret_manager.decode_secret", return_value=b"mocked_private_key"),
    patch(
        "prefect_snowflake.credentials.SnowflakeCredentials.save",
        new_callable=MagicMock,
    ),
    patch("prefect_snowflake.database.SnowflakeConnector.save", new_callable=MagicMock),
    patch("models.MetaCredentialsBlock.save", new_callable=MagicMock),
    patch("prefect.settings.PREFECT_API_URL") as mock_prefect_url,
):
    # Mock PREFECT_API_URL to return a valid string
    mock_prefect_url.value.return_value = "http://localhost:4200"

    # Load blocks module from specific path to avoid project-level blocks.py
    spec = importlib.util.spec_from_file_location("connector_blocks", blocks_path)
    connector_blocks = importlib.util.module_from_spec(spec)
    sys.modules["connector_blocks"] = connector_blocks
    spec.loader.exec_module(connector_blocks)

    MetaCredentialsBlock = connector_blocks.MetaCredentialsBlock


@pytest.mark.unit
class TestMetaCredentialsBlock:
    """Test suite for MetaCredentialsBlock."""

    def test_instantiate_with_valid_credentials(self) -> None:
        """Test creating MetaCredentialsBlock with valid credentials."""
        # Arrange
        dataset_id = "987654321"
        access_token = "secret_token_value"  # noqa: S105

        # Act
        block = MetaCredentialsBlock(
            dataset_id=dataset_id,
            access_token=access_token,
        )

        # Assert
        assert block.dataset_id == dataset_id
        assert isinstance(block.access_token, SecretStr)
        assert block.access_token.get_secret_value() == access_token

    def test_access_token_is_secret_str(self) -> None:
        """Test that access_token field is SecretStr type."""
        # Arrange
        dataset_id = "987654321"
        access_token = "secret_token_value"  # noqa: S105

        # Act
        block = MetaCredentialsBlock(
            dataset_id=dataset_id,
            access_token=access_token,
        )

        # Assert
        assert isinstance(block.access_token, SecretStr)
        assert str(block.access_token) == "**********"

    def test_block_type_name_is_correct(self) -> None:
        """Test that block type name is set correctly."""
        # Arrange
        block = MetaCredentialsBlock(
            dataset_id="456",
            access_token="secret",  # noqa: S106
        )

        # Act & Assert
        assert block._block_type_name == "Meta Conversions API Credentials"  # noqa: SLF001

    def test_block_has_logo_url(self) -> None:
        """Test that block has Meta logo URL."""
        # Arrange
        block = MetaCredentialsBlock(
            dataset_id="456",
            access_token="secret",  # noqa: S106
        )

        # Act & Assert
        assert (
            block._logo_url == "https://cdn.cdnlogo.com/logos/m/59/meta.svg"  # noqa: SLF001
        )

    def test_block_has_description(self) -> None:
        """Test that block has description."""
        # Arrange
        block = MetaCredentialsBlock(
            dataset_id="456",
            access_token="secret",  # noqa: S106
        )

        # Act & Assert
        assert "Meta Conversions API" in block._description  # noqa: SLF001
        assert "dataset_id" in block._description  # noqa: SLF001
        assert "access_token" in block._description  # noqa: SLF001

    def test_fields_are_accessible(self) -> None:
        """Test that all fields are accessible after instantiation."""
        # Arrange
        dataset_id = "test_dataset"
        access_token = "test_token"  # noqa: S105

        # Act
        block = MetaCredentialsBlock(
            dataset_id=dataset_id,
            access_token=access_token,
        )

        # Assert
        assert block.dataset_id == dataset_id
        assert block.access_token.get_secret_value() == access_token
