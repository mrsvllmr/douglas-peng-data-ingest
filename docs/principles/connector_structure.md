# 🏗️ Connector Structure

This document defines the **standardized structure** for all connectors in the [:simple-git: `PENG-data-ingestion-framework`](https://dev.azure.com/dglecom/DataHub/_git/PENG-data-ingest-framework?version=GBmain). Following this structure ensures consistency, maintainability, and seamless integration with the **:simple-prefect: Prefect** [orchestration](orchestration.md) and [monitoring](monitoring.md) systems.

## 📁 Standard Directory Structure

A new connector, for example `my_new_connector`, should be created in `prefect/connectors/` and have the following structure:

```bash
prefect/connectors/my_new_connector/
├── __init__.py
├── config.py
├── main.py
├── utils.py                    # Optional but recommended
├── schema.py                   # Optional, for complex schemas
├── blocks.py                   # Connector-specific Prefect blocks (required for ArgoCD deployments)
├── prefect.yaml
├── kustomization.yaml          # Required for ArgoCD-based pipeline execution
├── Dockerfile
└── local_debug_entrypoint.py
```

### Core Files (Required)

#### `__init__.py`

Makes the connector directory a Python package. Keep it minimal:

???+ example "`__init__.py` Template"

    ```python
    """My New Connector for extracting data from [Source] to [Destination]."""
    ```

#### `config.py`

Defines all [configuration](configuration.md) for the connector using **:simple-pydantic: Pydantic models**. This file centralizes source-specific settings, [:simple-snowflake: destination configuration](loading.md), and operational parameters.

???+ example "`config.py` Template"

    ```python
    """Configuration models for My New Connector.

    This module defines Pydantic models for connector configuration including
    source-specific settings, destination configuration, and operational parameters.
    """

    from enum import Enum
    from typing import Literal, Optional

    from pydantic import BaseModel, Field


    class Environment(str, Enum):
        """Environment enumeration."""

        DEV = "DEV"
        QA = "QA"
        PROD = "PROD"


    class SourceConfig(BaseModel):
        """Source-specific configuration."""

        api_key: str = Field(..., description="API key for source system")
        base_url: str = Field(default="https://api.example.com", description="Base API URL")


    class DestinationConfig(BaseModel):
        """Destination configuration for Snowflake."""

        snowflake_block_name: str = Field(..., description="Prefect block name")
        schema_contract: Literal["evolve", "discard_row", "freeze"] = Field(
            default="evolve", description="Schema evolution strategy"
        )
        write_disposition: Literal["append", "replace", "merge"] = Field(
            default="append", description="Write disposition for data loading"
        )

        def set_destination_credentials(self) -> None:
            """Set Snowflake credentials from Prefect block."""
            import os
            import dlt
            from prefect.blocks import Block

            block = Block.load("snowflake", self.snowflake_block_name)
            os.environ["DESTINATION__SNOWFLAKE__CREDENTIALS"] = block.to_json()


    class MyConnectorConfig(BaseModel):
        """Main connector configuration."""

        # Environment
        env: Environment = Field(..., description="Execution environment")
        dataset_name: str = Field(..., description="Target dataset name")

        # Nested configurations
        source_config: SourceConfig
        destination_config: DestinationConfig

        # Operational flags
        dev_mode: bool = Field(default=False, description="Enable development mode")
        integration_test_mode: bool = Field(default=False, description="Enable test cleanup")
        refresh_mode: Optional[Literal["drop_sources", "drop_resources", "drop_data"]] = Field(
            default=None, description="Refresh strategy"
        )
    ```

See the [Configuration Management](configuration.md) guide for detailed requirements.

#### `main.py`

The main entrypoint containing [:simple-prefect: Prefect](orchestration.md) flows/tasks and `dlt` [data extraction](extraction.md) logic.

**Before implementing your connector**, review:

- [Understanding `dlt` Core Concepts](#understanding-dlt-core-concepts) - Learn about sources, resources, and pipelines

!!! important "Prefect Task Granularity: Critical Architecture Decision"
    When integrating `dlt` with [:simple-prefect: Prefect](orchestration.md), you must choose the right task granularity pattern for your connector. See the detailed [Prefect Task Granularity: Trade-offs](orchestration.md#prefect-task-granularity-trade-offs) section in the orchestration guide for:

    - **Option A**: One Prefect task per source (recommended for most connectors)
    - **Option B**: Separate Prefect task per resource (for loosely-coupled resources)
    - **Option C**: Separate extract/normalize/load phases (advanced scenarios)

    This architectural choice significantly impacts maintainability, retry behavior, and observability.

??? example "`main.py` Template"

    ```python
    """Extract [Source] data and load to [Destination].

    This module provides the implementation for extracting data from [Source],
    transforming it as needed, and loading it into [Destination]. It defines
    Prefect tasks and flows for orchestrating the extraction and loading process.

    Example:
        To run the flow:

        ```python
        from prefect.connectors.my_new_connector.main import my_connector_flow
        from prefect.connectors.my_new_connector.config import MyConnectorConfig

        config = MyConnectorConfig(...)
        result = my_connector_flow(config)
        ```
    """

    from pathlib import Path
    import dlt
    from dlt.common.pipeline import LoadInfo, get_dlt_pipelines_dir
    from dlt.sources import DltResource, DltSource
    from config import MyConnectorConfig

    from prefect import flow, get_run_logger, task


    @task(name="Extract Data from Source")
    @dlt.source
    def my_source(config: MyConnectorConfig) -> DltResource:
        """Extract data from source system.

        Args:
            config: Connector configuration object.

        Returns:
            Configured dlt resource for loading.
        """
        logger = get_run_logger()
        logger.info("Starting data extraction...")

        # Implement extraction logic
        pass


    @task(name="Load Data to Destination")
    def load_to_destination(
        pipeline: dlt.Pipeline,
        source: DltSource,
        config: MyConnectorConfig,
    ) -> LoadInfo:
        """Load extracted data to destination.

        Args:
            pipeline: The dlt pipeline instance.
            source: The dlt source containing resources to load.
            config: Connector configuration object.

        Returns:
            Load information with metrics about the operation.
        """
        pipeline_args = {
            "data": source,
            "schema_contract": config.destination_config.schema_contract,
            "loader_file_format": "parquet",
        }

        if config.refresh_mode:
            pipeline_args["refresh"] = config.refresh_mode

        return pipeline.run(**pipeline_args)


    @flow(name="my-connector-flow")
    def my_connector_flow(config: MyConnectorConfig) -> LoadInfo:
        """Main connector flow.

        Args:
            config: Connector configuration object.

        Returns:
            Load information with metrics about the operation.
        """
        logger = get_run_logger()
        logger.info("Starting connector flow...")

        # Set credentials
        config.destination_config.set_destination_credentials()

        # Set pipeline directory
        pipelines_dir = str(Path(get_dlt_pipelines_dir()) / config.env)
        logger.info(f"Pipelines directory: {pipelines_dir}")

        # Create pipeline
        pipeline = dlt.pipeline(
            pipeline_name="my_connector",
            destination="snowflake",
            dataset_name=config.dataset_name,
            pipelines_dir=pipelines_dir,
            dev_mode=config.dev_mode,
            progress="log",
        )

        # Extract and load
        source = my_source(config)
        load_info = load_to_destination(pipeline, source, config)

        logger.info(f"✅ Data loaded successfully: {load_info}")

        # Cleanup for integration tests
        if config.integration_test_mode:
            from utils import cleanup_pipeline
            cleanup_pipeline(pipeline)

        return load_info
    ```

**Key requirements**:

- Use `@task` decorator for major operations (extract, transform, load)
- Use `@flow` decorator for the main entrypoint
- Always use `get_run_logger()` for logging within tasks/flows
- Set credentials before creating the pipeline
- Support `integration_test_mode` for cleanup
- See [Extraction Principles](extraction.md) for best practices
- See [Testing Guidelines](testing.md) for integration test requirements
- See [Understanding `dlt` Core Concepts](#understanding-dlt-core-concepts) for sources, resources, and pipelines
- See [Prefect Task Granularity](orchestration.md#prefect-task-granularity-trade-offs) for architectural patterns

#### `prefect.yaml`

The [deployment definition](orchestration.md) file for the connector. **Must** include:

1. Build steps for Docker image creation
2. Deployments for `_qa` and `_prod` environments
3. **Mandatory** `test_` deployment for [integration testing](testing.md)
4. Environment-specific parameters and schedules

??? example "`prefect.yaml` Template"

    ```yaml
    name: my_new_connector
    prefect-version: 3.6.27

    build:
    - prefect.deployments.steps.run_shell_script:
        id: get-execution-env
        script: |
            chmod +x prefect/get_env.py
            python prefect/get_env.py
        stream_output: true

    - prefect.deployments.steps.run_shell_script:
        id: get-dlt-dir
        script: |
            python prefect/get_dlt_dir.py
        stream_output: true

    - prefect_docker.deployments.steps.build_docker_image:
        id: build_image
        requires: prefect-docker==0.7.1
        image_name: europe-west4-docker.pkg.dev/prj-dgl-c-assets/containers/datahub-peng-dif-my-connector
        tag: "{{ get-execution-env.stdout }}"
        dockerfile: prefect/connectors/my_new_connector/Dockerfile
        platform: linux/amd64
        buildargs:
            DEPENDENCY_GROUP: my_new_connector
            CONNECTOR_NAME: my_new_connector

    push:
    - prefect_docker.deployments.steps.push_docker_image:
        requires: prefect-docker==0.7.1
        image_name: "{{ build_image.image_name }}"
        tag: "{{ build_image.tag }}"
        credentials: "{{ prefect.blocks.docker-registry-credentials.google-artifact-registry }}"

    pull:
    - prefect.deployments.steps.set_working_directory:
        directory: /opt

    definitions:
    work_pools:
        base_pool: &base_pool
        name: standard
        job_variables:
            image: "{{ build_image.image_name }}:{{ build_image.tag }}"
            volume: "{{ get-dlt-dir.stdout }}"

        production_work_pool: &production_work_pool
        <<: *base_pool
        work_queue_name: production

        qa_work_pool: &qa_work_pool
        <<: *base_pool
        work_queue_name: quality-assurance

        integration_test_work_pool: &integration_test_work_pool
        <<: *base_pool
        work_queue_name: fastlane

    concurrency_limits:
        cancel_concurrent_runs: &cancel_concurrent_runs
        limit: 1
        collision_strategy: "CANCEL_NEW"

    deployments:
    # PRODUCTION
    - name: my_connector_prod
        work_pool: *production_work_pool
        entrypoint: prefect/connectors/my_new_connector/main.py:my_connector_flow
        parameters:
        config:
            dataset_name: my_connector
            env: PROD
            # ... other parameters
        schedules:
        - cron: "0 2 * * *"
            timezone: "Europe/Berlin"
            active: true

    # QA
    - name: my_connector_qa
        work_pool: *qa_work_pool
        entrypoint: prefect/connectors/my_new_connector/main.py:my_connector_flow
        parameters:
        config:
            dataset_name: my_connector
            env: QA
            # ... other parameters

    # INTEGRATION TEST (MANDATORY)
    - name: test_my_connector
        work_pool: *integration_test_work_pool
        entrypoint: prefect/connectors/my_new_connector/main.py:my_connector_flow
        parameters:
        config:
            dataset_name: my_connector_integration_test
            env: QA
            integration_test_mode: true
            # ... minimal test parameters
    ```

**Naming requirements**:

- Production: Must end with `_prod`
- QA: Must end with `_qa`
- Integration tests: Must start with `test_`

See [Orchestration](orchestration.md) for deployment best practices.

#### `Dockerfile`

Multi-stage Dockerfile using **UV package manager** for fast, reproducible builds. All connectors use this standardized approach for consistent containerization.

??? example "`Dockerfile` Template"

    ```dockerfile
        # Stage 1: Builder stage for dependencies
        FROM python:3.11-slim AS builder

        ARG CONNECTOR_NAME
        ARG DEPENDENCY_GROUP

        # Copy only necessary files for dependency installation
        COPY pyproject.toml .
        COPY uv.lock* ./

        # Set up UV environment
        COPY --from=ghcr.io/astral-sh/uv:0.11.7 /uv /uvx /bin/

        ENV UV_LINK_MODE=copy \
            UV_COMPILE_BYTECODE=1 \
            UV_PYTHON_DOWNLOADS=never \
            UV_PROJECT_ENVIRONMENT=/opt/.venv

        # Create a virtual environment and install dependencies
        WORKDIR /opt
        RUN uv sync \
            --frozen \
            --no-group dev \
            --group $DEPENDENCY_GROUP

        # Stage 2: Final runtime stage
        FROM python:3.11-slim

        ARG CONNECTOR_NAME

        # Copy the virtual environment from the builder stage
        COPY --from=builder /opt/.venv /opt/.venv

        # Create directory structure and copy application code
        WORKDIR /opt
        RUN mkdir -p prefect/connectors/$CONNECTOR_NAME
        COPY ./prefect/connectors/$CONNECTOR_NAME/ ./prefect/connectors/$CONNECTOR_NAME/

        # Set the virtual environment path
        ENV PATH="/opt/.venv/bin:$PATH"
    ```

**Key aspects**:

- **Multi-stage build**: Separates build dependencies from runtime, reducing image size
- **UV package manager**: 10-100x faster than `pip` for dependency installation
- **Build arguments**: `DEPENDENCY_GROUP` and `CONNECTOR_NAME` for flexible builds
- **Virtual environment**: Isolated Python environment copied to runtime stage
- **Bytecode compilation**: Pre-compiles Python files for faster startup

#### `kustomization.yaml`

Required for pipeline execution via **ArgoCD**. The CI/CD pipelines no longer invoke `prefect deploy` directly from the Azure Pipelines agent. Instead, they trigger an ArgoCD sync which creates a Kubernetes Job that runs the deploy inside the cluster — avoiding cross-cluster communication and the need for ADO agents to reach Prefect server directly.

The `kustomization.yaml` tells ArgoCD which connector source files to package into a Kubernetes `ConfigMap`. That ConfigMap is mounted into the Kubernetes Job at runtime, making the connector code available to the runner container without baking each connector into the shared runner image.

???+ example "`kustomization.yaml` Template"

    ```yaml
    apiVersion: kustomize.config.k8s.io/v1beta1
    kind: Kustomization

    configMapGenerator:
      - name: my-new-connector-connector
        options:
          disableNameSuffixHash: true
        files:
          - __init__.py
          - blocks.py
          - config.py
          - Dockerfile
          - local_debug_entrypoint.py
          - main.py
          - prefect.yaml
          # Add any other connector-specific files (utils.py, schema.py, etc.)
    ```

**Key requirements**:

- The `name` must match the `ConfigMap` name expected by the ArgoCD app's Helm values
- `disableNameSuffixHash: true` prevents Kustomize from appending a content hash to the name (required for stable ArgoCD references)
- List every file the connector needs at runtime — all files are mounted into the Kubernetes Job

!!! warning "Pipeline skips connectors without `kustomization.yaml`"
    The CI/CD pipeline checks for the presence of `kustomization.yaml` before triggering an ArgoCD sync. Connectors without this file are silently skipped. If your connector is not deploying, verify this file exists.

#### `blocks.py`

Defines and registers the connector-specific **Prefect Blocks** (credentials, connection details) required by this connector's flows. This file is executed as a separate ArgoCD-managed Job (`prefect-blocks-{connector}-{env}`) before the deployment job runs, ensuring credentials are available in Prefect when the flow executes.

The file uses the `PREFECT_API_URL` to determine which environment it is running in and registers the appropriate set of blocks:

???+ example "`blocks.py` Template"

    ```python
    """Prefect blocks for My New Connector."""

    import os

    from prefect_snowflake.database import SnowflakeConnector
    from prefect_snowflake.credentials import SnowflakeCredentials
    from secret_manager import decode_secret
    from prefect.settings import PREFECT_API_URL

    snowflake_credentials_prd = SnowflakeCredentials(
        user="PREFECT",
        private_key=decode_secret("PREFECT_SNOWFLAKE_PRIVATE_KEY"),
        private_key_passphrase=os.environ.get("PREFECT_SNOWFLAKE_PRIVATE_KEY_PASSPHRASE"),
        account="ub50861.west-europe.azure",
        role="S_PRD_PREFECT",
    )

    snowflake_connector_prd = SnowflakeConnector(
        database="STG_PRD",
        schema_="MY_CONNECTOR",
        warehouse="LOADER_PRD",
        credentials=snowflake_credentials_prd,
    )

    # Register environment-specific blocks
    if any(
        uri in PREFECT_API_URL.value()
        for uri in ["localhost", "prefect-dev", "prefect-stg"]
    ):
        snowflake_connector_dev.save(name="snowflake-my-connector-dev", overwrite=True)
    else:
        snowflake_connector_prd.save(name="snowflake-my-connector-prd", overwrite=True)
    ```

See a real-world example in [`adobe_analytics_dlt/blocks.py`](https://dev.azure.com/dglecom/DataHub/_git/PENG-data-ingest-framework?version=GBmain&path=/prefect/connectors/adobe_analytics_dlt/blocks.py).

#### `local_debug_entrypoint.py`

Script for local development and debugging without requiring Prefect deployment. See [Testing Guidelines](testing.md) for local development best practices.

??? example "`local_debug_entrypoint.py` Template"

    ```python
        """Local debug entrypoint for My New Connector.

        This script facilitates local development and debugging by running the
        Prefect flow with test parameters without requiring a full Prefect deployment.

        Usage:
            python prefect/connectors/my_new_connector/local_debug_entrypoint.py
        """

        import logging
        from datetime import datetime

        from config import MyConnectorConfig, SourceConfig, DestinationConfig
        from main import my_connector_flow

        # Configure logging
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
        )

        if __name__ == "__main__":
            # Create test configuration
            config = MyConnectorConfig(
                dataset_name="my_connector_dev",
                env="DEV",
                dev_mode=True,
                source_config=SourceConfig(
                    # ... test parameters
                ),
                destination_config=DestinationConfig(
                    snowflake_block_name="snowflake-dev",
                    schema_contract="evolve",
                    write_disposition="append",
                ),
            )

            # Run the flow
            result = my_connector_flow(config)
            print(f"\n✅ Flow completed successfully: {result}")
    ```

### Optional Files (Recommended)

#### `utils.py`

Utility functions used across the connector for common operations like cleanup, data processing, and helpers.

??? example "`utils.py` Template"

    ```python
    """Utility functions for My New Connector.

    This module provides helper functions for data processing, cleanup,
    and other common operations.
    """

    import dlt
    from prefect import get_run_logger


    def cleanup_pipeline(pipeline: dlt.Pipeline) -> None:
        """Clean up pipeline state after integration tests.

        Drops the pipeline's schema and removes state information.
        Should only be called in integration test mode.

        Args:
            pipeline: The dlt pipeline instance to clean up.
        """
        logger = get_run_logger()
        logger.info("Cleaning up pipeline state...")

        try:
            pipeline.drop()
            logger.info("✅ Pipeline cleanup completed")
        except Exception:
            logger.exception("Failed to clean up pipeline")
    ```

#### `schema.py`

For connectors with complex schemas requiring explicit definitions. See [Extraction Principles](extraction.md) for schema best practices.

??? example "`schema.py` Template"

    ```python
    """Schema definitions for My New Connector.

    This module defines explicit schemas for data structures to ensure
    consistent data types and validation.
    """

    from dlt.common.schema.typing import TColumnSchema


    def get_table_schema() -> list[TColumnSchema]:
        """Define explicit schema for main table.

        Returns:
            List of column schema definitions.
        """
        return [
            {"name": "id", "data_type": "bigint", "nullable": False},
            {"name": "email", "data_type": "text", "nullable": False},
            {"name": "created_at", "data_type": "timestamp", "nullable": False},
            {"name": "metadata", "data_type": "json", "nullable": True},
        ]
    ```

## ✅ Code Style Compliance

Before creating a pull request, ensure your code complies with:

- **Python**: Follow the [:simple-python: Python Style Guide](../style_guides/python.md)
- **YAML**: Follow the [:simple-yaml: YAML Style Guide](../style_guides/yaml.md)
- **`dlt`**: Follow the [`dlt` Style Guide](../style_guides/dlt.md)

## 🏭 Production Examples

For complete, production-ready implementations demonstrating different architectural patterns:

- **[adobe_analytics_dlt](https://dev.azure.com/dglecom/DataHub/_git/PENG-data-ingest-framework?path=/prefect/connectors/adobe_analytics_dlt)**: Filesystem source with separate sources for lookup files vs data files, tar archive extraction
- **[message_broker_dlt](https://dev.azure.com/dglecom/DataHub/_git/PENG-data-ingest-framework?path=/prefect/connectors/message_broker_dlt)**: Single source yielding multiple resources (one per message type), incremental loading with filesystem state
- **[bigquery_emarsys](https://dev.azure.com/dglecom/DataHub/_git/PENG-data-ingest-framework?path=/prefect/connectors/bigquery_emarsys)**: BigQuery source extracting large tables with schema-per-country pattern

Each demonstrates best practices for different source types and loading patterns.

## 📚 Understanding `dlt` Core Concepts

Before implementing connectors, it's essential to understand the three core `dlt` building blocks that power the [data extraction](extraction.md) process.

### Sources (`@dlt.source`)

A source is a function decorated with `@dlt.source` that returns one or more resources. Sources handle:

- **Extraction logic**: Reading data from APIs, databases, files, etc.
- **Resource generation**: Creating individual data streams
- **Schema management**: Optional schema definitions and table configurations
- **Authentication**: Managing credentials and API connections

Sources should avoid heavy computation - they primarily _define_ what to extract, while the actual extraction happens during `pipeline.run()`.

### Resources (`@dlt.resource` or `dlt.resource()`)

Resources are the fundamental units of data in `dlt`. Each resource represents:

- **A single data stream**: One resource typically loads to one table
- **Extraction iterator**: A generator/iterator that yields data items
- **Schema hints**: Column definitions, primary keys, write dispositions
- **Incremental state**: For stateful, incremental loading patterns
- **Transformations**: Optional data filtering, mapping, and enrichment

Resources can be:

- Directly decorated functions (`@dlt.resource`)
- Dynamically created within sources (`dlt.resource(...)`)
- Derived from other resources using transformers (`@dlt.transformer`)

### Pipelines (`dlt.pipeline`)

A pipeline orchestrates the complete ETL process:

- **Extract**: Evaluates sources/resources and collects data
- **Normalize**: Validates schemas, applies transformations, prepares load packages
- **Load**: Writes data to the destination ([:simple-snowflake: Snowflake](loading.md) in our case)

When you call `pipeline.run(source)`, `dlt` executes all three phases. Alternatively, you can separate these phases for finer control:

```python
# Standard approach (recommended for most cases)
load_info = pipeline.run(source)

# Separated phases (for advanced scenarios)
extract_info = pipeline.extract(source)
normalize_info = pipeline.normalize()
load_info = pipeline.load()
```

See the [`dlt` documentation](https://dlthub.com/docs/general-usage) for comprehensive details.

**Real-world examples**:

- **[message_broker_dlt](https://dev.azure.com/dglecom/DataHub/_git/PENG-data-ingest-framework?path=/prefect/connectors/message_broker_dlt/main.py)**: One source yields multiple resources (one per message type)
- **[adobe_analytics_dlt](https://dev.azure.com/dglecom/DataHub/_git/PENG-data-ingest-framework?path=/prefect/connectors/adobe_analytics_dlt/main.py)**: Separate sources for lookup files vs data files
