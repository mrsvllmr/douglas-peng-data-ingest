# 🧪 Testing

A robust testing strategy is essential for building reliable [data pipelines](extraction.md). This document describes our comprehensive testing requirements and best practices for [connectors](connector_structure.md) in the [`dlt`](https://dlthub.com/docs/intro)/[:simple-prefect: Prefect](https://docs.prefect.io/) ecosystem.

## 🎯 Testing Philosophy

Our testing approach follows a multi-layered strategy:

1. **Local Development Testing**: Manual testing during development using local [:simple-prefect: Prefect](https://docs.prefect.io/latest/develop/run-flows-locally/) server
2. **Integration Testing**: Automated end-to-end testing via CI/CD pipeline
3. **Unit Testing**: Isolated testing of business logic and transformations (planned)

## 💻 Local Development Testing

Before creating a pull request, you **must** test your connector locally to verify it works correctly.

### Prerequisites

1. **Local Prefect Server**: Run a local [:simple-prefect: Prefect](https://docs.prefect.io/latest/develop/run-flows-locally/) instance for testing
2. **:simple-prefect: Prefect Blocks**: Create necessary [credential blocks](configuration.md) locally
3. **Test Data**: Ensure access to test datasets in source systems

### Setting Up Local Environment

#### 1. Start Local Prefect Server

```bash
# Start the Prefect server
prefect server start
```

#### 2. Create Required Prefect Blocks

Create [:simple-prefect: credential blocks](https://docs.prefect.io/latest/develop/blocks/) for local testing:

???+ example "Create Local Prefect Blocks"

    ```python
    # create_blocks.py
    from prefect_gcp import GcpCredentials
    from prefect_snowflake.database import SnowflakeConnector
    import json

    # Create GCP credentials block
    gcp_creds = GcpCredentials(
        service_account_info=json.loads(open("path/to/service-account.json").read())
    )
    gcp_creds.save("gcs-connector-dev", overwrite=True)

    # Create Snowflake credentials block
    snowflake_conn = SnowflakeConnector(
        account="your-account",
        user="your-user",
        password="your-password",
        database="DEV_DB",
        schema="DEV_SCHEMA",
        warehouse="DEV_WH",
        role="DEV_ROLE",
    )
    snowflake_conn.save("snowflake-connector-dev", overwrite=True)
    ```

Run the script:

```bash
python create_blocks.py
```

### Using `local_debug_entrypoint.py`

Each [connector](connector_structure.md) must include a `local_debug_entrypoint.py` script for easy local testing.

For a real-world example, see [:simple-git: `message_broker_dlt/local_debug_entrypoint.py`](https://dev.azure.com/dglecom/DataHub/_git/PENG-data-ingest-framework?version=GBmain&path=/prefect/connectors/message_broker_dlt/local_debug_entrypoint.py) which demonstrates the standard pattern for local debugging.

#### Running Locally

```bash
# From the project root
python prefect/connectors/my_connector/local_debug_entrypoint.py
```

### Debugging Tips

#### View :simple-prefect: Prefect UI

Access the [:simple-prefect: Prefect UI](https://docs.prefect.io/latest/ui/overview/) at `http://127.0.0.1:4200` to:

- View flow run status
- Inspect logs
- Check task execution times
- Analyze error traces

#### Check `dlt` State

Inspect [`dlt` pipeline state](https://dlthub.com/docs/general-usage/state) using Python or CLI:

**Option 1: Python API**

```python
import dlt

# Load pipeline
pipeline = dlt.pipeline(pipeline_name="my_connector", destination="snowflake")

# Check state
print(pipeline.state)
print(pipeline.schema)

# List datasets
for dataset in pipeline.list_datasets():
    print(dataset)
```

**Option 2: CLI Commands**

```bash
# Show pipeline information
dlt pipeline my_connector info

# Show pipeline schema
dlt pipeline my_connector schema

# Show pipeline trace (last run)
dlt pipeline my_connector trace

# List all pipelines
dlt pipeline --list-pipelines
```

See the [`dlt` CLI documentation](https://dlthub.com/docs/reference/command-line-interface#dlt-pipeline) for all available commands.

#### Test Incremental Loading

```python
# First run - full load
result1 = my_connector_flow(config)
print(f"First run: {result1.rows} rows")

# Second run - should load only new data
result2 = my_connector_flow(config)
print(f"Second run: {result2.rows} rows")

# Verify: second run should load 0 or fewer rows (only new data)
```

## 🔄 Integration Testing

Integration testing is **mandatory** and automatically runs as part of our [CI/CD pipeline](../devops/pr_checks.md).

!!! tip "Multiple Integration Tests Supported"
    Connectors can have multiple integration test deployments to test different scenarios (e.g., different tenants, data sources, or configurations).

    Simply create additional deployments with the `test_` prefix, such as `test_my_connector_tenant_a`, `test_my_connector_tenant_b`, etc. Each will be automatically discovered and executed by the CI/CD pipeline.

### Test Deployment Requirements

Every [connector](connector_structure.md) must have at least one deployment with a `test_` prefix in [`prefect.yaml`](orchestration.md):

???+ example "Integration Test Deployment Configuration"

    ```yaml
    - name: test_my_connector
      work_pool: *integration_test_work_pool
      description: Integration test for My Connector
      entrypoint: prefect/connectors/my_connector/main.py:my_connector_flow
      parameters:
        config:
          dataset_name: my_connector_integration_test
          env: QA
          dev_mode: true
          integration_test_mode: true
          source_config:
            bucket_name: test-bucket
            service_account_block_name: gcs-connector-qa
            initial_value: "2024-01-01T00:00:00.00-00:00"
            end_value: "2024-01-02T00:00:00.00-00:00"
          destination_config:
            snowflake_block_name: snowflake-connector-qa
            schema_contract: evolve
            write_disposition: replace
      tags:
        - integration-test
        - my-connector
    ```

### Integration Test Characteristics

A proper integration test deployment must:

1. **Use `test_` Prefix**: Name must start with `test_`
2. **Enable Test Mode**: Set `integration_test_mode: true`
3. **Enable Dev Mode**: Set `dev_mode: true`
4. **Limit Data**: Process minimal data (1 day, sample size, etc.)
5. **Use `QA` Environment**: Set `env: QA`
6. **Clean Up**: Drop [:simple-snowflake: Snowflake](loading.md) objects after completion
7. **Fast Execution**: Complete within 5-10 minutes

### Understanding `dev_mode` vs `integration_test_mode`

These two configuration flags serve different purposes:

**`dev_mode`** ([`dlt` feature](https://dlthub.com/docs/general-usage/pipeline#do-experiments-with-dev-mode)):

- Built-in [`dlt` pipeline mode](https://dlthub.com/docs/general-usage/pipeline#do-experiments-with-dev-mode) for experimentation
- Modifies pipeline behavior to allow rapid iteration
- **Effects**:
  - Drops and recreates the pipeline's schema with each run
  - Removes pipeline state between runs
  - Allows breaking schema changes without manual intervention
  - Useful during development when schema is still evolving
- Use for: Local development, schema design, rapid iteration

**`integration_test_mode`** (Custom connector feature):

- User-defined flag in [connector configuration](configuration.md)
- Signals that the connector should perform cleanup after execution
- **Effects**:
  - Triggers cleanup of [:simple-snowflake: Snowflake](loading.md) objects (schemas, tables) after the flow completes
  - Implemented via custom `cleanup_pipeline()` function (see [:simple-git: example](https://dev.azure.com/dglecom/DataHub/_git/PENG-data-ingest-framework?version=GBmain&path=/prefect/connectors/adobe_analytics_dlt/utils.py))
  - Ensures test artifacts don't accumulate in destination
  - **Mandatory** for all integration test deployments
- Use for: CI/CD integration tests, automated testing

!!! important "Cleanup is Mandatory for Integration Tests"
    All integration test deployments **must** implement and execute a `cleanup_pipeline()` function when `integration_test_mode: true`. This function should drop all created [:simple-snowflake: Snowflake](loading.md) objects (schemas, tables) to prevent test data accumulation. See [:simple-git: `adobe_analytics_dlt/utils.py`](https://dev.azure.com/dglecom/DataHub/_git/PENG-data-ingest-framework?version=GBmain&path=/prefect/connectors/adobe_analytics_dlt/utils.py) for a reference implementation.

### Supporting Integration Test Mode in Code

#### Configuration

Add `integration_test_mode` flag to your [:simple-pydantic: config](configuration.md):

```python
class MyConnectorConfig(BaseModel):
    """Connector configuration."""

    # ... other fields ...

    integration_test_mode: bool = False
    """If True, enables integration test mode with cleanup."""
```

#### Flow Implementation

Handle integration test mode in your [:simple-prefect: flow](orchestration.md):

???+ example "Flow with Integration Test Mode Support"

    ```python
    @flow(name="my-connector-flow")
    def my_connector_flow(config: MyConnectorConfig) -> LoadInfo:
        """Main connector flow."""
        logger = get_run_logger()

        # Log test mode status
        if config.integration_test_mode:
            logger.info("🧪 Running in INTEGRATION TEST mode")

        # Set credentials
        config.destination_config.set_destination_credentials()

        # Create pipeline
        pipeline = dlt.pipeline(
            pipeline_name="my_connector",
            destination="snowflake",
            dataset_name=config.dataset_name,
            pipelines_dir=pipelines_dir,
            dev_mode=config.dev_mode,
        )

        # Extract and load
        source = extract_data(config)
        load_info = load_data(pipeline, source, config)

        # Clean up for integration tests
        if config.integration_test_mode:
            cleanup_pipeline(pipeline)

        return load_info
    ```

#### Cleanup Utility

Implement cleanup in `utils.py` (see [:simple-git: example implementation](https://dev.azure.com/dglecom/DataHub/_git/PENG-data-ingest-framework?version=GBmain&path=/prefect/connectors/adobe_analytics_dlt/utils.py)):

???+ example "Cleanup Pipeline Function"

    ```python
    def cleanup_pipeline(pipeline: dlt.Pipeline) -> None:
        """Clean up pipeline state after integration tests.

        This function drops the pipeline's schema and removes all state
        information. It should only be called when integration_test_mode
        is enabled.

        Args:
            pipeline: The dlt pipeline instance to clean up.

        Raises:
            Exception: If cleanup fails (logged but not raised).
        """
        logger = get_run_logger()
        logger.info("🧹 Cleaning up pipeline state...")

        try:
            # Drop schema and all data
            pipeline.drop()
            logger.info("✅ Pipeline cleanup completed successfully")

        except Exception:
            logger.exception("❌ Failed to clean up pipeline")
            # Don't raise - cleanup failure shouldn't fail the test
    ```

### CI/CD Pipeline Behavior

When you create a pull request:

1. **Discovery**: CI/CD detects which connectors changed and checks for `kustomization.yaml`
2. **Blocks deployment**: ArgoCD syncs a Kubernetes Job that runs the connector's `blocks.py`, registering credentials in Prefect
3. **Deployment**: ArgoCD syncs a Kubernetes Job that runs `prefect deploy -n "test_*"` inside the cluster
4. **Execution**: The pipeline triggers and watches the `test_*` flow runs in Prefect
5. **Validation**: Checks for successful flow run completion

**Integration test must pass** before PR can be merged.

!!! info "Why ArgoCD instead of direct `prefect deploy`?"
    Deployments are orchestrated via **ArgoCD** rather than invoking `prefect deploy` directly from the Azure Pipelines agent. This avoids cross-cluster network communication and removes the need for ADO agents to have direct access to Prefect server or the production Kubernetes cluster. The pipeline triggers an ArgoCD sync; ArgoCD creates a Kubernetes Job inside the cluster that handles the rest.

    A connector is only picked up by the ArgoCD-based flow if it has a `kustomization.yaml` — see [Connector Structure](connector_structure.md#kustomizationyaml).

### Global vs. Connector-Specific Blocks

Credentials are deployed in two layers before integration tests run:

**Global blocks** (`prefect/blocks.py`):
: Registers shared infrastructure blocks (Docker registry, Snowflake base credentials, common GCS/Azure Blob accounts) needed by all connectors. Deployed once per pipeline run via the `prefect-blocks-{env}` ArgoCD app.

**Connector-specific blocks** (`prefect/connectors/{connector}/blocks.py`):
: Registers blocks that are unique to a specific connector (connector-specific Snowflake schemas, dedicated GCS buckets, third-party API credentials). Deployed per-connector via the `prefect-blocks-{connector}-{env}` ArgoCD app, before the connector's test deployment runs.

Both layers are executed as separate Kubernetes Jobs managed by ArgoCD. If a connector does not have a `blocks.py`, the connector-specific blocks step is skipped.

## 🔬 Unit Testing

!!! info "Unit Testing: Planned Future Enhancement"
    We currently do not have unit testing infrastructure in place, but we plan to introduce comprehensive unit testing using [`pytest`](https://docs.pytest.org/) in the future. While not currently enforced, developers are encouraged to start writing unit tests following the patterns described below to prepare for this transition.

### Recommended Structure

```text
prefect/connectors/my_connector/
├── tests/
│   ├── __init__.py
│   ├── test_config.py
│   ├── test_transformers.py
│   ├── test_utils.py
│   └── fixtures/
│       └── sample_data.json
```

### Example Unit Tests

#### Testing Configuration

???+ example "Configuration Validation Tests"

    ```python
    # tests/test_config.py
    import pytest
    from datetime import datetime
    from config import MyConnectorConfig, SourceConfig, DestinationConfig


    def test_config_validation():
        """Test that configuration validates correctly."""
        config = MyConnectorConfig(
            dataset_name="test",
            env="DEV",
            source_config=SourceConfig(
                bucket_name="test-bucket",
                service_account_block_name="test-block",
            ),
            destination_config=DestinationConfig(
                snowflake_block_name="test-snowflake",
                schema_contract="evolve",
                write_disposition="append",
            ),
        )

        assert config.dataset_name == "test"
        assert config.env == "DEV"


    def test_invalid_env_raises_error():
        """Test that invalid environment raises validation error."""
        with pytest.raises(ValueError):
            MyConnectorConfig(
                dataset_name="test",
                env="INVALID",  # Should raise
                source_config=SourceConfig(...),
                destination_config=DestinationConfig(...),
            )
    ```

#### Testing Transformers

???+ example "Transformer Tests"

    ```python
    # tests/test_transformers.py
    import pytest
    from unittest.mock import Mock
    from utils import process_data


    def test_process_data_enriches_metadata():
        """Test that process_data adds required metadata fields."""
        mock_file = Mock()
        mock_file.file_name = "test.json"
        mock_file.size_in_bytes = 1024

        input_data = {"id": 1, "value": "test"}

        result = list(process_data([mock_file], input_data))

        assert "filename" in result[0]
        assert result[0]["filename"] == "test.json"
        assert "size_in_bytes" in result[0]
    ```

#### Testing Utilities

???+ example "Utility Function Tests"

    ```python
    # tests/test_utils.py
    import pytest
    from unittest.mock import Mock, patch
    from utils import cleanup_pipeline


    def test_cleanup_pipeline_calls_drop():
        """Test that cleanup_pipeline calls pipeline.drop()."""
        mock_pipeline = Mock()

        cleanup_pipeline(mock_pipeline)

        mock_pipeline.drop.assert_called_once()


    def test_cleanup_pipeline_handles_errors():
        """Test that cleanup errors are logged but don't raise."""
        mock_pipeline = Mock()
        mock_pipeline.drop.side_effect = Exception("Test error")

        # Should not raise
        cleanup_pipeline(mock_pipeline)
    ```

### Running Unit Tests

Once implemented, run tests with:

```bash
# Run all tests
pytest prefect/connectors/my_connector/tests/

# Run with coverage
pytest --cov=prefect/connectors/my_connector --cov-report=html

# Run specific test file
pytest prefect/connectors/my_connector/tests/test_config.py
```

## 💡 Testing Best Practices

### 1. Test with Realistic Data

Use real-world data samples that represent actual use cases:

```python
# fixtures/sample_data.json
[
    {"id": 1, "email": "user1@example.com", "created_at": "2024-01-01T00:00:00Z"},
    {"id": 2, "email": "user2@example.com", "created_at": "2024-01-02T00:00:00Z"}
]
```

### 2. Test Edge Cases

```python
def test_handles_empty_data():
    """Test that pipeline handles empty data gracefully."""
    config = MyConnectorConfig(...)
    result = my_connector_flow(config)
    assert result.rows == 0


def test_handles_malformed_data():
    """Test that pipeline logs but doesn't fail on malformed data."""
    # Test with invalid JSON, missing fields, etc.
    pass
```

### 3. Test Incremental Loading

???+ example "Incremental Loading Test"

    ```python
    def test_incremental_loading_prevents_duplicates():
        """Test that incremental loading doesn't create duplicates."""
        config = MyConnectorConfig(...)

        # First run
        result1 = my_connector_flow(config)
        rows1 = result1.rows

        # Second run with same data
        result2 = my_connector_flow(config)
        rows2 = result2.rows

        # Should load 0 rows (no new data)
        assert rows2 == 0
    ```

### 4. Test Error Scenarios

```python
def test_handles_credential_errors():
    """Test that invalid credentials raise appropriate errors."""
    config = MyConnectorConfig(...)
    config.source_config.service_account_block_name = "invalid-block"

    with pytest.raises(Exception):
        my_connector_flow(config)
```

### 5. Use Mocks for External Dependencies

???+ example "Mocking External Dependencies"

    ```python
    from unittest.mock import Mock, patch

    @patch("prefect_gcp.GcpCredentials.load")
    def test_connector_with_mock_credentials(mock_load):
        """Test connector logic without real GCP credentials."""
        mock_creds = Mock()
        mock_load.return_value = mock_creds

        # Test logic here
        pass
    ```

## ✅ Summary Checklist

Before submitting a PR:

**Local Testing**:

- [ ] Connector runs successfully with local [:simple-prefect: Prefect](https://docs.prefect.io/latest/develop/run-flows-locally/) server
- [ ] Data is extracted from source
- [ ] [`dev_mode`](https://dlthub.com/docs/general-usage/pipeline#do-experiments-with-dev-mode) enabled for test deployment
- [ ] Data is loaded to [:simple-snowflake: Snowflake](loading.md) destination
- [ ] Schema is created correctly
- [ ] Incremental loading works (run twice, verify no duplicates)
- [ ] Error handling works (test with invalid credentials)
- [ ] Logging is comprehensive and helpful
- [ ] [`dlt` pipeline state](https://dlthub.com/docs/general-usage/state) is managed correctly
- [ ] `local_debug_entrypoint.py` script works

**Integration Testing**:

- [ ] `test_` deployment exists in `prefect.yaml`
- [ ] `kustomization.yaml` exists and lists all connector source files (required for ArgoCD pipeline execution)
- [ ] `blocks.py` exists if the connector needs its own Prefect credential blocks
- [ ] `integration_test_mode` supported in [:simple-pydantic: config](configuration.md)
- [ ] Cleanup implemented in `utils.py` (drops [:simple-snowflake: Snowflake](loading.md) objects)
- [ ] Test processes minimal data (< 10 minutes)
- [ ] All edge cases considered
- [ ] Multiple test scenarios covered (if applicable)
