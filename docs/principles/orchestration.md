# :simple-prefect: Orchestration with Prefect

[:simple-prefect: Prefect](https://docs.prefect.io/) is our orchestrator of choice for managing [data ingestion](data_ingestion.md) workflows. This document outlines how to structure Prefect flows, tasks, and deployments to build robust, observable, and maintainable data pipelines within our [`dlt`](https://dlthub.com/docs/intro)-based framework.

## 🎯 Core Concepts

### Flows (`@flow`)

A **flow** is the main entrypoint of your connector and represents the entire data ingestion workflow. Each connector should have exactly one primary flow.

**Characteristics**:

- Orchestrates the overall workflow
- Handles high-level error handling and retries
- Manages pipeline lifecycle (setup, execution, cleanup)
- Provides observability through the [:simple-prefect: Prefect UI](https://docs.prefect.io/latest/develop/logging/)

???+ example "Main Connector Flow"

    ```python
    from prefect import flow, get_run_logger
    from config import MyConnectorConfig

    @flow(name="my-connector-flow")
    def my_connector_flow(config: MyConnectorConfig) -> LoadInfo:
        """Main connector flow for extracting and loading data.

        This flow orchestrates the entire data ingestion process from source
        to destination, including credential setup, data extraction,
        transformation, and loading.

        Args:
            config: Connector configuration object containing all settings
                for source, destination, and pipeline behavior.

        Returns:
            LoadInfo: Information about the completed load operation including
                metrics on rows processed, files created, and load duration.
        """
        logger = get_run_logger()
        logger.info("Starting connector flow")

        # Set up credentials
        config.destination_config.set_destination_credentials()

        # Create and configure pipeline
        pipeline = create_pipeline(config)

        # Extract data
        source = extract_data(config)

        # Load data
        load_info = load_data(pipeline, source, config)

        # Cleanup if needed
        if config.integration_test_mode:
            cleanup_pipeline(pipeline)

        return load_info
    ```

**Flow naming conventions**:

- Use descriptive, action-oriented names
- Use kebab-case (hyphens): `copy-adobe-analytics-to-snowflake`
- Include source and destination when relevant

### Tasks (`@task`)

A **task** is a discrete unit of work within a flow. Break down your connector logic into tasks to improve:

- **Observability**: Track progress of individual operations
- **Retry behavior**: Configure different retry strategies per operation
- **Parallelization**: Run independent tasks concurrently
- **Caching**: Reuse results of expensive operations

**When to create a task**:

- Data extraction operations
- Data transformation steps
- Loading operations
- Credential setup
- Validation checks
- Cleanup operations

???+ example "Data Extraction Task"

    ```python
    from prefect import task, get_run_logger
    import dlt

    @task(
        name="Extract Data from Source",
        retries=3,
        retry_delay_seconds=60,
    )
    @dlt.source
    def extract_data(config: MyConnectorConfig) -> DltResource:
        """Extract data from source system.

        Implements retry logic for transient failures and provides
        detailed logging for troubleshooting.

        Args:
            config: Connector configuration.

        Returns:
            dlt resource ready for loading.
        """
        logger = get_run_logger()
        logger.info("Starting data extraction")

        # Extraction logic here
        pass
    ```

**Task configuration options**:

- `name`: Human-readable task name for the UI
- `retries`: Number of retry attempts (default: 0)
- `retry_delay_seconds`: Delay between retries (default: 0)
- `cache_policy`: Caching strategy for results
- `timeout_seconds`: Maximum execution time

### Task vs Flow Decision Matrix

| Characteristic | Use Task | Use Flow |
|----------------|----------|----------|
| Top-level entry point | ❌ | ✅ |
| Called from deployment | ❌ | ✅ |
| Needs retry logic | ✅ | ✅ |
| Part of larger workflow | ✅ | ❌ |
| Independent operation | ✅ | ❌ |
| Orchestrates other operations | ❌ | ✅ |

## 🔗 Combining `dlt` with :simple-prefect: Prefect

### `dlt` Decorators with Prefect Tasks

You can combine [`dlt` decorators](https://dlthub.com/docs/general-usage/source) (`@dlt.source`, `@dlt.resource`, `@dlt.transformer`) with [:simple-prefect: Prefect's `@task`](https://docs.prefect.io/latest/develop/write-tasks/):

```python
@task(name="Create Data Source")
@dlt.source
def my_source(config: Config) -> Iterator[DltResource]:
    """Create dlt source with Prefect task tracking."""
    # dlt source logic
    pass

@task(name="Transform Data")
@dlt.transformer(standalone=True)
def transform_data(items: Iterator) -> Iterator:
    """Transform data with both dlt and Prefect features."""
    # Transformation logic
    pass
```

**Benefits**:

- [:simple-prefect: Prefect](https://docs.prefect.io/latest/develop/logging/) tracks execution in the UI
- Automatic retry logic for failures
- Logging integrated with Prefect
- Task-level metrics and observability

### Pipeline Creation Pattern

Always create the [`dlt` pipeline](https://dlthub.com/docs/general-usage/pipeline) inside your flow, not as a global variable:

```python
# ✅ GOOD - Pipeline created in flow
@flow(name="my-flow")
def my_flow(config: Config):
    pipeline = dlt.pipeline(
        pipeline_name="my_pipeline",
        destination="snowflake",
        dataset_name=config.dataset_name,
    )
    # Use pipeline
    pass

# ❌ BAD - Global pipeline
pipeline = dlt.pipeline(...)

@flow(name="my-flow")
def my_flow(config: Config):
    # Use global pipeline - will cause issues
    pass
```

## 🎯 Prefect Task Granularity: Trade-offs

When integrating `dlt` with [:simple-prefect: Prefect](https://docs.prefect.io/), you have architectural choices about task granularity. This section helps you choose the right pattern for your [connector](connector_structure.md).

### Option A: One Prefect Task per Source

**Recommended for most connectors** - Single task that yields multiple [`dlt` resources](https://dlthub.com/docs/general-usage/resource):

???+ example "Single Task Yielding Multiple Resources"

    ```python
    @task(name="Extract and Load Data")
    @dlt.source
    def my_source(config: MyConnectorConfig) -> Iterator[DltResource]:
        """Single task that yields multiple resources."""
        yield dlt.resource(data_stream_1, name="table_1")
        yield dlt.resource(data_stream_2, name="table_2")
        yield dlt.resource(data_stream_3, name="table_3")
    ```

**Pros**:

- Simpler architecture
- Single state for related resources
- Easier to maintain
- Better for tightly-coupled data

**Cons**:

- If one resource fails, entire task fails
- Less granular retry control
- Harder to parallelize individual resources

### Option B: Separate Prefect Task per Resource

**For loosely-coupled resources** - Each resource in its own task:

???+ example "Separate Task per Resource"

    ```python
    @task(name="Extract Table 1")
    def source_table_1(config: MyConnectorConfig) -> DltResource:
        """Separate task for table 1."""
        return dlt.resource(data_stream_1, name="table_1")

    @task(name="Extract Table 2")
    def source_table_2(config: MyConnectorConfig) -> DltResource:
        """Separate task for table 2."""
        return dlt.resource(data_stream_2, name="table_2")
    ```

**Pros**:

- Granular retry/failure handling per table
- Can run resources in parallel Prefect tasks
- Independent monitoring per resource
- Useful for large, independent tables

**Cons**:

- More complex architecture
- Separate state per task
- More boilerplate code

### Option C: Separate Extract/Normalize/Load Phases

**Advanced scenarios only** - Separate tasks for each [`dlt` phase](https://dlthub.com/docs/reference/explainers/how-dlt-works):

???+ example "Separated Extract/Normalize/Load"

    ```python
    @task(name="Extract Data")
    def extract_task(pipeline: dlt.Pipeline, source: DltSource) -> None:
        pipeline.extract(source)

    @task(name="Normalize Data")
    def normalize_task(pipeline: dlt.Pipeline) -> None:
        pipeline.normalize()

    @task(name="Load Data")
    def load_task(pipeline: dlt.Pipeline) -> LoadInfo:
        return pipeline.load()
    ```

**Use cases**:

- Need custom validation between phases
- Want to checkpoint extracted data before normalization
- Require separate retry policies per phase
- Advanced debugging scenarios

### Recommendation

Start with **Option A** (one task per source yielding multiple resources) unless you have specific requirements for more granular control.

**Real-world examples**:

- **[:simple-git: message_broker_dlt](https://dev.azure.com/dglecom/DataHub/_git/PENG-data-ingest-framework?version=GBmain&path=/prefect/connectors/message_broker_dlt/main.py)**: One source yields multiple resources (one per message type)
- **[:simple-git: adobe_analytics_dlt](https://dev.azure.com/dglecom/DataHub/_git/PENG-data-ingest-framework?version=GBmain&path=/prefect/connectors/adobe_analytics_dlt/main.py)**: Separate sources for lookup files vs data files

## 🚀 Deployments

### Deployment Structure in `prefect.yaml`

All [:simple-prefect: deployments](https://docs.prefect.io/latest/deploy/infrastructure-concepts/deploy/) for a connector are defined in its `prefect.yaml` file. This file contains:

1. **Build steps**: How to build the Docker image
2. **Push steps**: How to push the image to the registry
3. **Pull steps**: How to pull the code in the worker
4. **Definitions**: Reusable configuration blocks (work pools, parameters, schedules)
5. **Deployments**: Actual deployment configurations

### Mandatory Deployment Environments

!!! important "Integration Test Deployment is Mandatory"
    Every connector **must** have an integration test deployment (starting with `test_`) for automated [testing](testing.md) in CI/CD. This is enforced by our pull request validation pipeline.

Each connector **must** have at least three deployments:

#### 1. Production Deployment (`_prod` suffix)

???+ example "Production Deployment Configuration"

    ```yaml
    - name: my_connector_prod
      work_pool: *production_work_pool
      description: Production deployment for My Connector
      entrypoint: prefect/connectors/my_connector/main.py:my_connector_flow
      parameters:
        config:
          dataset_name: my_connector
          env: PROD
          dev_mode: false
          source_config:
            bucket_name: my-bucket-prod
            service_account_block_name: gcs-connector-prod
          destination_config:
            snowflake_block_name: snowflake-connector-prod
            schema_contract:
              tables: evolve
              columns: freeze
              data_type: freeze
            write_disposition: merge
            merge_key: id
      schedules:
        - cron: "0 2 * * *"
          timezone: "Europe/Berlin"
          active: true
      tags:
        - production
        - my-connector
      version: "{{ get-execution-env.stdout }}"
      concurrency_limit:
        limit: 1
        collision_strategy: "CANCEL_NEW"
    ```

**Key characteristics**:

- Name ends with `_prod`
- Uses production work pool/queue
- Has production credentials
- Includes schedule
- Strict [:simple-snowflake: schema contract](data_loading.md)
- Active [concurrency limits](https://docs.prefect.io/latest/develop/global-concurrency-limits/)

#### 2. QA Deployment (`_qa` suffix)

???+ example "QA Deployment Configuration"

    ```yaml
    - name: my_connector_qa
      work_pool: *qa_work_pool
      description: QA deployment for My Connector
      entrypoint: prefect/connectors/my_connector/main.py:my_connector_flow
      parameters:
        config:
          dataset_name: my_connector_qa
          env: QA
          dev_mode: false
          source_config:
            bucket_name: my-bucket-qa
            service_account_block_name: gcs-connector-qa
          destination_config:
            snowflake_block_name: snowflake-connector-qa
            schema_contract:
              tables: evolve
              columns: freeze
              data_type: freeze
      schedules:
        - cron: "0 18 * * *"
          timezone: "Europe/Berlin"
          active: true
      tags:
        - qa
        - my-connector
    ```

**Key characteristics**:

- Name ends with `_qa`
- Uses `QA` work pool/queue
- Has `QA`/`DEV` credentials
- May have different schedule than `PROD`
- Can have more lenient settings

#### 3. Integration Test Deployment (`test_` prefix) - **MANDATORY**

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
            bucket_name: my-bucket-qa
            service_account_block_name: gcs-connector-qa
            initial_value: "2024-01-01T00:00:00.00-00:00"
            end_value: "2024-01-02T00:00:00.00-00:00"  # Limit date range
          destination_config:
            snowflake_block_name: snowflake-connector-qa
            schema_contract: evolve  # More lenient for tests
      tags:
        - integration-test
        - my-connector
    ```

**Key characteristics**:

- Name starts with `test_`
- Uses fastlane work pool for quick execution
- Enables `integration_test_mode: true`
- Enables `dev_mode: true`
- Processes minimal data (limited date range, sample size)
- Cleans up after execution
- **No schedule** (triggered by CI/CD)

### Naming Conventions

**Critical**: Deployment names must follow these patterns for CI/CD automation:

- Production: `*_prod`
- QA: `*_qa`
- Integration tests: `test_*`

!!! warning "Naming Validation in CI/CD"
    These naming conventions are enforced by [:simple-git: `validate_prefect_deployment_names.py`](https://dev.azure.com/dglecom/DataHub/_git/PENG-data-ingest-framework?version=GBmain&path=/.azure-pipelines/scripts/validate_prefect_deployment_names.py) in the [:simple-git: PR validation pipeline](https://dev.azure.com/dglecom/DataHub/_git/PENG-data-ingest-framework?version=GBmain&path=/.azure-pipelines/pr.yml). Invalid names will cause deployment validation failures and prevent merging.

### Work Pools and Queues

[Work pools](https://docs.prefect.io/latest/deploy/infrastructure-concepts/work-pools/) define where and how your flow runs:

???+ example "Work Pool Definitions"

    ```yaml
    definitions:
      work_pools:
        base_pool: &base_pool
          name: docker
          job_variables:
            image: "{{ build_image.image_name }}:{{ build_image.tag }}"
            volume: "{{ get-dlt-dir.stdout }}"  # Mount dlt state directory

        production_work_pool: &production_work_pool
          <<: *base_pool
          work_queue_name: production

        qa_work_pool: &qa_work_pool
          <<: *base_pool
          work_queue_name: quality-assurance

        integration_test_work_pool: &integration_test_work_pool
          <<: *base_pool
          work_queue_name: fastlane  # High-priority queue for tests
    ```

**Purpose of different queues**:

- `production`: `PROD` workloads with resource guarantees
- `quality-assurance`: `QA` testing and validation
- `fastlane`: Quick execution for CI/CD integration tests

### Concurrency Control

Control [concurrent executions](https://docs.prefect.io/latest/develop/global-concurrency-limits/) to prevent conflicts:

???+ example "Concurrency Limit Configuration"

    ```yaml
    definitions:
      concurrency_limits:
        cancel_concurrent_runs: &cancel_concurrent_runs
          limit: 1
          collision_strategy: "CANCEL_NEW"  # Cancel new runs if one is active

    deployments:
      - name: my_connector_prod
        concurrency_limit: *cancel_concurrent_runs
    ```

**Collision strategies**:

- `CANCEL_NEW`: Cancel incoming run if limit reached (recommended)
- `ENQUEUE`: Queue incoming runs

!!! bug "Use `CANCEL_NEW` as Default Strategy"
    We use `CANCEL_NEW` as the default collision strategy due to a bug in [:simple-prefect: Prefect](https://github.com/PrefectHQ/prefect/issues) where the internal `DeploymentScheduler` task sometimes creates multiple flow runs for a single schedule, resulting in duplicate executions.

    Setting `collision_strategy: "CANCEL_NEW"` with `limit: 1` prevents these duplicate runs from executing concurrently.

### Schedules

Define when your connector runs using [Prefect schedules](https://docs.prefect.io/latest/automate/add-schedules/):

???+ example "Schedule Configuration"

    ```yaml
    schedules:
      - cron: "0 2 * * *"  # Daily at 2 AM
        timezone: "Europe/Berlin"
        active: true
      - cron: "0 */6 * * *"  # Every 6 hours
        timezone: "Europe/Berlin"
        active: false  # Can be activated later
    ```

**Best practices**:

- Use UTC or explicitly set timezone
- Stagger schedules to avoid resource contention
- Consider source system refresh schedules
- Test schedules in `QA` before `PROD`

### Parameter Management with YAML Anchors

Use [YAML anchors](https://yaml.org/spec/1.2.2/#3222-anchors-and-aliases) to avoid duplication and maintain consistency across deployments:

???+ example "Parameter Management with Anchors"

    ```yaml
    definitions:
      parameters:
        common_source_config: &common_source_config
          bucket_name: my-bucket
          service_account_block_name: gcs-connector

        qa_params: &qa_params
          dataset_name: my_connector
          env: QA
          source_config:
            <<: *common_source_config
            bucket_name: my-bucket-qa

        prod_params: &prod_params
          dataset_name: my_connector
          env: PROD
          source_config:
            <<: *common_source_config
            bucket_name: my-bucket-prod

    deployments:
      - name: my_connector_qa
        parameters:
          config: *qa_params

      - name: my_connector_prod
        parameters:
          config: *prod_params
    ```

## ⚠️ Error Handling and Retries

### Task-Level Retries

Configure [retries](https://docs.prefect.io/latest/develop/write-tasks/#task-retries) for individual tasks:

???+ example "Task with Retry Configuration"

    ```python
    @task(
        name="Extract Data",
        retries=3,
        retry_delay_seconds=[60, 120, 300],  # Exponential backoff
    )
    def extract_data(config: Config):
        """Extract with automatic retries."""
        pass
    ```

### Flow-Level Error Handling

Handle errors gracefully in your flow:

???+ example "Flow with Error Handling"

    ```python
    @flow(name="my-flow")
    def my_flow(config: Config):
        logger = get_run_logger()

        try:
            # Main workflow
            source = extract_data(config)
            load_info = load_data(source, config)

        except Exception as e:
            logger.error(f"Flow failed: {e}")
            # Send notifications, cleanup, etc.
            raise

        finally:
            # Always cleanup if in test mode
            if config.integration_test_mode:
                cleanup_pipeline(pipeline)
    ```

### `dlt` Error Handling

[`dlt` has built-in error handling](https://dlthub.com/docs/running-in-production/running#handle-exceptions) and retry logic. Logs are automatically captured by [:simple-prefect: Prefect](https://docs.prefect.io/latest/develop/logging/):

```python
# dlt will automatically retry transient failures
pipeline.run(data=source)
```

## ✨ Best Practices

### 1. Use Descriptive Names

```python
# ✅ GOOD
@task(name="Extract Adobe Analytics Data from GCS")
def extract_adobe_analytics_data(config):
    pass

# ❌ BAD
@task(name="Extract")
def extract(config):
    pass
```

### 2. Log Extensively

Use [:simple-prefect: Prefect's logging](https://docs.prefect.io/latest/develop/logging/) for comprehensive observability:

```python
@task(name="Load Data")
def load_data(pipeline, source, config):
    logger = get_run_logger()

    logger.info(f"Starting load to {config.dataset_name}")
    logger.debug(f"Pipeline config: {pipeline.config}")
    logger.warning("Potential issue detected")
    logger.error("Operation failed")

    load_info = pipeline.run(data=source)

    logger.info(f"✅ Loaded {load_info.rows} rows in {load_info.duration}s")
    return load_info
```

### 3. Use Type Hints

```python
from dlt.common.pipeline import LoadInfo
from config import MyConnectorConfig

@flow(name="my-flow")
def my_flow(config: MyConnectorConfig) -> LoadInfo:
    """Flow with proper type hints."""
    pass
```

### 4. Validate Configuration Early

Leverage [:simple-pydantic: Pydantic](configuration.md) for configuration validation:

```python
@flow(name="my-flow")
def my_flow(config: MyConnectorConfig):
    logger = get_run_logger()

    # Log configuration for debugging
    logger.info(f"Environment: {config.env}")
    logger.info(f"Dataset: {config.dataset_name}")
    logger.info(f"Dev mode: {config.dev_mode}")

    # Pydantic will validate config structure
    # Add additional validation if needed
    if config.env == "PROD" and config.dev_mode:
        raise ValueError("Cannot use dev_mode in production")
```

### 5. Support Multiple Environments

```python
@flow(name="my-flow")
def my_flow(config: MyConnectorConfig):
    # Environment-aware behavior
    if config.env != "PROD":
        logger.warning(f"Non-prod environment: limiting to {config.max_items} items")
        source = source.add_limit(max_items=config.max_items)
```

## 📚 Additional Resources

For complete examples of well-structured [:simple-prefect: Prefect](https://docs.prefect.io/) deployments, see:

- **[:simple-git: message_broker_dlt/prefect.yaml](https://dev.azure.com/dglecom/DataHub/_git/PENG-data-ingest-framework?version=GBmain&path=/prefect/connectors/message_broker_dlt/prefect.yaml)** - Simple, clean structure
- **[:simple-git: adobe_analytics_dlt/prefect.yaml](https://dev.azure.com/dglecom/DataHub/_git/PENG-data-ingest-framework?version=GBmain&path=/prefect/connectors/adobe_analytics_dlt/prefect.yaml)** - Multiple tenants/deployments
- **[:simple-git: bigquery_emarsys/prefect.yaml](https://dev.azure.com/dglecom/DataHub/_git/PENG-data-ingest-framework?version=GBmain&path=/prefect/connectors/bigquery_emarsys/prefect.yaml)** - Complex parameter management

**Official Documentation**:

- [Prefect Documentation](https://docs.prefect.io/)
- [`dlt` Documentation](https://dlthub.com/docs/intro)
- [Prefect Deployments Guide](https://docs.prefect.io/latest/deploy/infrastructure-concepts/deploy/)
- [Prefect Work Pools](https://docs.prefect.io/latest/deploy/infrastructure-concepts/work-pools/)
- [Prefect Logging](https://docs.prefect.io/latest/develop/logging/)
