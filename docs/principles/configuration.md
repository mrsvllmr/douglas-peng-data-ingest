# ⚙️ Configuration Management

Consistent and secure configuration is crucial for the reliability of our data pipelines. This document outlines the standards for managing configuration for all connectors in the `dlt`/[:simple-prefect: Prefect](orchestration.md) ecosystem.

## 🏛️ Configuration Architecture

Each connector follows a three-layer configuration architecture:

1. **Static Configuration**: Hardcoded defaults and immutable settings in `config.py`
2. **Environment Configuration**: Environment-specific parameters passed via `prefect.yaml`
3. **Secret Management**: Sensitive credentials stored in [:simple-prefect: Prefect Blocks]([orchestration.md](https://docs.prefect.io/v3/concepts/blocks))

## 📝 `config.py` Structure

Each [connector](connector_structure.md) **must** have a `config.py` file that contains all configuration-related code. We use **:simple-pydantic: Pydantic** `BaseModel` classes to define strongly-typed configuration objects with validation.

### Required Components

#### 1. Source Configuration Dataclass

Define a dataclass for the source system configuration (e.g., GCS, BigQuery, API):

```python
from dataclasses import dataclass
from datetime import datetime

@dataclass
class GcsBucketSource:
    """Configuration for Google Cloud Storage source connection.

    Attributes:
        bucket_name: Name of the GCS bucket containing the files.
        service_account_block_name: Name of the Prefect GCP credentials block.
        file_path: Path within the bucket where files are located.
        file_glob: Optional pattern to match specific files.
        incremental: Whether to use incremental loading.
        initial_value: Start date for incremental loading.
        end_value: Optional end date for incremental loading.
    """

    bucket_name: str
    service_account_block_name: str
    file_path: str
    file_glob: str | None = None
    incremental: bool = True
    initial_value: datetime | None = None
    end_value: datetime | None = None
```

#### 2. Destination Configuration Dataclass

Define a dataclass for the destination system (typically [:simple-snowflake: Snowflake](data_loading.md)):

```python
from dataclasses import dataclass
from dlt.common.schema.typing import TSchemaContract, TWriteDispositionConfig

@dataclass
class SnowflakeDestination:
    """Configuration for Snowflake destination connection.

    Attributes:
        snowflake_block_name: Name of the Prefect Snowflake credentials block.
        schema_contract: Schema evolution behavior.
        write_disposition: How to write data (append/replace/merge).
        merge_key: Optional key to use for merge operations.
    """

    snowflake_block_name: str
    schema_contract: TSchemaContract
    write_disposition: TWriteDispositionConfig
    merge_key: str | None = None

    def set_snowflake_credentials(self) -> None:
        """Load Snowflake credentials from Prefect block and set environment variables.

        This method loads credentials and sets the environment variables that dlt
        expects for Snowflake connections.
        """
        import os
        from prefect_snowflake.database import SnowflakeConnector

        connector = SnowflakeConnector.load(self.snowflake_block_name)
        prefix = "DESTINATION__SNOWFLAKE__CREDENTIALS_"

        os.environ[f"{prefix}_HOST"] = connector.credentials.account
        os.environ[f"{prefix}_DATABASE"] = connector.database
        os.environ[f"{prefix}_SCHEMA"] = connector.schema_
        os.environ[f"{prefix}_USERNAME"] = connector.credentials.user
        os.environ[f"{prefix}_ROLE"] = connector.credentials.role
        os.environ[f"{prefix}_WAREHOUSE"] = connector.warehouse
        os.environ[f"{prefix}_PRIVATE_KEY_PASSPHRASE"] = (
            connector.credentials.private_key_passphrase.get_secret_value()
        )
        os.environ[f"{prefix}_PRIVATE_KEY"] = (
            connector.credentials.private_key.get_secret_value().decode("utf-8")
        )
```

#### 3. Main Configuration Pydantic Model

Combine source and destination configs in a **:simple-pydantic: Pydantic** model:

```python
from typing import Literal
from pydantic import BaseModel
from dlt.common.pipeline import TRefreshMode

class MyConnectorConfig(BaseModel):
    """Main configuration for the connector pipeline.

    Attributes:
        dataset_name: Name of the dataset in the destination.
        env: Target environment (DEV/QA/PROD).
        source_config: Source system configuration.
        destination_config: Destination system configuration.
        refresh_mode: Optional pipeline refresh mode.
        dev_mode: Whether to run in development mode.
        integration_test_mode: Whether this is an integration test run.
    """

    dataset_name: str
    env: Literal["DEV", "QA", "PROD"]
    source_config: GcsBucketSource
    destination_config: SnowflakeDestination

    # Optional pipeline settings
    refresh_mode: TRefreshMode | None = None
    dev_mode: bool = False
    integration_test_mode: bool = False

    # Environment-dependent settings
    max_items: int | None = 2  # For non-PROD environments
    sample_size: int | None = None

    @property
    def is_prod_env(self) -> bool:
        """Check if running in production environment."""
        return self.env == "PROD"

    def model_post_init(self, _: dict | None = None) -> None:
        """Configure dlt settings after model initialization."""
        import dlt

        # Set pipeline-wide configurations
        if self.is_prod_env:
            dlt.config["normalize.workers"] = 4
            dlt.config["load.workers"] = 4
```

## 🔐 Credential Management with Prefect Blocks

### Loading GCP Credentials

```python
from prefect_gcp import GcpCredentials
from dlt.sources.credentials import GcpServiceAccountCredentials

def get_gcs_credentials(self) -> GcpServiceAccountCredentials:
    """Load GCP credentials from Prefect block.

    Returns:
        GcpServiceAccountCredentials: Credentials object for dlt filesystem source.
    """
    gcp_credentials_block = GcpCredentials.load(
        self.source_config.service_account_block_name
    )

    return GcpServiceAccountCredentials.from_service_account_json(
        gcp_credentials_block.service_account_info.get_secret_value()
    )
```

### Loading Snowflake Credentials

[:simple-snowflake: Snowflake](data_loading.md) credentials are loaded and set as environment variables (see the `set_snowflake_credentials` method above). This approach allows `dlt` to [**automatically discover**](https://dlthub.com/docs/walkthroughs/add_credentials#reading-credentials-from-environment-variables) and use the credentials.

**Important**: Always call `set_snowflake_credentials()` before creating the `dlt` [pipeline](connector_structure.md#pipelines-dltpipeline):

```python
@flow(name="my-connector-flow")
def my_connector_flow(config: MyConnectorConfig) -> LoadInfo:
    """Main connector flow."""
    # Set credentials first
    config.destination_config.set_snowflake_credentials()

    # Then create pipeline
    pipeline = dlt.pipeline(...)
```

## 🌍 Environment-Specific Parameters

Parameters that vary between environments should be defined in `prefect.yaml` and passed to the [:simple-prefect: Prefect flow](orchestration.md). This includes:

- API endpoints (prod vs. sandbox)
- Bucket names
- Initial load dates
- Concurrency limits
- Schedules

??? example "Example from `prefect.yaml`"

    ```yaml
    definitions:
      parameters:
        qa_parameters: &qa_parameters
          env: QA
          dataset_name: my_connector
          source_config:
            bucket_name: my-bucket-qa
            initial_value: "2024-01-01T00:00:00.00-00:00"
            service_account_block_name: gcs-connector-qa
          destination_config:
            snowflake_block_name: snowflake-connector-qa
            schema_contract:
              tables: evolve
              columns: freeze
              data_type: freeze
            write_disposition: append

        prod_parameters: &prod_parameters
          env: PROD
          dataset_name: my_connector
          source_config:
            bucket_name: my-bucket-prod
            initial_value: "2023-01-01T00:00:00.00-00:00"
            service_account_block_name: gcs-connector-prod
          destination_config:
            snowflake_block_name: snowflake-connector-prod
            schema_contract:
              tables: evolve
              columns: freeze
              data_type: freeze
            write_disposition: merge
            merge_key: id

    deployments:
      - name: my_connector_prod
        parameters:
          config: *prod_params
    ```

## ✨ Configuration Best Practices

### 1. Use Type Hints

Always use type hints for all configuration attributes:

```python
# Good
bucket_name: str
initial_value: datetime | None = None

# Bad
bucket_name = None
initial_value = None
```

### 2. Provide Defaults

Provide sensible defaults for optional parameters:

```python
@dataclass
class SourceConfig:
    bucket_name: str
    incremental: bool = True  # Default to incremental
    file_glob: str | None = None  # Optional
```

### 3. Use Properties for Computed Values

Use `@property` for values that are computed from other attributes:

```python
class Config(BaseModel):
    tenant_id: str
    project_id: str

    @property
    def full_table_name(self) -> str:
        """Generate full table name from tenant and project."""
        return f"{self.project_id}_{self.tenant_id}"
```

### 4. Validate Configuration

Use **:simple-pydantic: Pydantic** validators for complex validation:

```python
from pydantic import field_validator

class Config(BaseModel):
    initial_value: datetime
    end_value: datetime | None = None

    @field_validator("end_value")
    @classmethod
    def validate_end_after_start(cls, v: datetime | None, info) -> datetime | None:
        """Ensure end_value is after initial_value."""
        if v and info.data.get("initial_value") and v < info.data["initial_value"]:
            raise ValueError("end_value must be after initial_value")
        return v
```

### 5. Document Everything

Use comprehensive docstrings following Google style:

```python
@dataclass
class SourceConfig:
    """Configuration for data source connection.

    This class encapsulates all settings required to connect to and extract
    data from the source system. It handles authentication, file selection,
    and incremental loading parameters.

    Attributes:
        bucket_name: The name of the cloud storage bucket. Must be accessible
            with the provided credentials.
        service_account_block_name: Name of the Prefect block containing
            service account credentials. The block must be created before
            deployment.
        file_glob: Optional glob pattern for file selection. Supports standard
            glob wildcards (*, **, ?). If None, processes all files.
        incremental: If True, tracks processed files and only processes new
            or modified files on subsequent runs.

    Example:
        ```python
        config = SourceConfig(
            bucket_name="my-data-lake",
            service_account_block_name="gcs-prod-creds",
            file_glob="data/**/*.json",
            incremental=True,
        )
        ```
    """
    bucket_name: str
    service_account_block_name: str
    file_glob: str | None = None
    incremental: bool = True
```

### 6. Separate Concerns

Keep different configuration aspects in separate classes:

```python
# Good - Separation of concerns
@dataclass
class SourceConfig:
    """Source-specific configuration."""
    pass

@dataclass
class DestinationConfig:
    """Destination-specific configuration."""
    pass

class PipelineConfig(BaseModel):
    """Overall pipeline configuration."""
    source_config: SourceConfig
    destination_config: DestinationConfig
```

### 7. Use Literal Types for Enums

Use `Literal` types for finite sets of values:

```python
from typing import Literal

class Config(BaseModel):
    env: Literal["DEV", "QA", "PROD"]
    write_disposition: Literal["append", "replace", "merge"]
```

## 🧪 Configuration Testing

Always test your configuration with invalid inputs:

```python
def test_config_validation():
    """Test that invalid configuration raises appropriate errors."""
    with pytest.raises(ValueError):
        Config(
            env="INVALID",  # Should raise error
            dataset_name="test",
        )
```

## 📚 Example: Complete Configuration Files

See production-ready examples that follow all these best practices:

- **[adobe_analytics_dlt/config.py](https://dev.azure.com/dglecom/DataHub/_git/PENG-data-ingest-framework?version=GBmain&path=/prefect/connectors/adobe_analytics_dlt/config.py)**: Filesystem source configuration with tar archive handling
- **[message_broker_dlt/config.py](https://dev.azure.com/dglecom/DataHub/_git/PENG-data-ingest-framework?version=GBmain&path=/prefect/connectors/message_broker_dlt/config.py)**: Message broker configuration with multiple message types
