# 🚀 Data Ingestion with `dlt`

This section provides comprehensive guidelines for using [`dlt`](https://dlthub.com/docs/intro) (data load tool) to build robust, idempotent, and maintainable data ingestion pipelines within the [:simple-prefect: Prefect](orchestration.md) framework.

## 🎯 Core Principles

### Idempotency

All connectors **must** be idempotent, meaning that re-running a pipeline with the same parameters should not result in duplicate data or corrupted state. This is critical for:

- Automatic retries after failures
- Manual re-runs for troubleshooting
- Backfilling historical data
- Disaster recovery scenarios

### Pipeline Architecture

Each [connector](connector_structure.md) should follow a clear separation of concerns:

1. **Source Definition** ([`@dlt.source`](https://dlthub.com/docs/general-usage/source)): Defines how to extract data from the source system
2. **Resource Definition** ([`@dlt.resource`](https://dlthub.com/docs/general-usage/resource)): Represents a single data stream or table
3. **Transformers** ([`@dlt.transformer`](https://dlthub.com/docs/general-usage/resource#process-resources-with-dlttransformer)): Applies transformations to data streams
4. **Flow Orchestration** ([:simple-prefect: `@flow`](orchestration.md)): Coordinates the entire pipeline execution

## 📈 Incremental Loading

### Basic Incremental Loading

Use [`dlt.sources.incremental`](https://dlthub.com/docs/general-usage/incremental-loading) to track the [state](https://dlthub.com/docs/general-usage/state) of your data extraction. This is the primary mechanism for achieving idempotency:

```python
import dlt
from dlt.sources.incremental import Incremental

@dlt.resource
def my_resource(
    updated_at: Incremental[datetime] = dlt.sources.incremental(
        "updated_at",
        initial_value=datetime(2024, 1, 1),
    ),
):
    """Extract data incrementally based on update timestamp."""
    # Your extraction logic here
    pass
```

### Cursor Field Selection

Choose cursor fields carefully:

- **Timestamps**: Prefer immutable timestamp fields like `created_at` or `modified_at`
- **IDs**: Use monotonically increasing IDs when timestamps are not available
- **High Cardinality**: For very high cardinality cursor fields (billions of unique values), disable deduplication by setting `primary_key=()` to improve performance

### State Management

The [incremental state](https://dlthub.com/docs/general-usage/state) is automatically persisted by `dlt` between runs. Access state information for logging:

```python
if not resource.state.get("incremental") or config.refresh_mode:
    logger.info("Running in initial/refresh mode")
else:
    last_value = resource.state["incremental"]["cursor_field"]["last_value"]
    logger.info(f"Incremental update from {last_value}")
```

## 📝 Write Dispositions

Choose the appropriate [write disposition](https://dlthub.com/docs/general-usage/incremental-loading#choosing-a-write-disposition) based on your use case:

### `append` (Default)

Use for immutable event data or when you want to keep all historical records:

```python
resource.apply_hints(write_disposition="append")
```

**Use cases**: Logs, events, transactions, audit trails

### `replace`

Use for dimension tables or reference data that should be completely refreshed:

```python
resource.apply_hints(write_disposition="replace")
```

**Use cases**: Lookup tables, reference data, daily snapshots

### `merge`

Use for slowly changing dimensions or when you need to upsert records:

```python
resource.apply_hints(
    write_disposition="merge",
    primary_key="id",
)
```

**Use cases**: Customer profiles, product catalogs, denormalized datasets

**Requirements**:

- Must define a `primary_key` for merge operations
- Source data must include the primary key field
- Slower than append but ensures data correctness

!!! important "Recommended for Idempotency"
    The `merge` write disposition is **best suited to adhere to the idempotency principle** and should be used for most use cases where data might change or where you need to ensure that re-running the pipeline doesn't create duplicates.

    It automatically handles **deduplication** based on the primary key, making your pipelines resilient to retries and re-runs. See the [`dlt` documentation on merge](https://dlthub.com/docs/general-usage/incremental-loading#merge-incremental_loading) for more details.

## 📋 Schema Management

### Schema Contracts

[Schema contracts](https://dlthub.com/docs/general-usage/schema-contracts) control how `dlt` handles schema evolution. Always define explicit schema contracts in production:

```python
pipeline.run(
    data=source,
    schema_contract={
        "tables": "evolve",      # Allow new tables
        "columns": "freeze",     # Reject new columns
        "data_type": "freeze",   # Reject data type changes
    },
)
```

**Recommended settings by environment**:

| Environment | `tables` | `columns` | `data_type` | Description |
|-------------|----------|-----------|-------------|-------------|
| `DEV` | `evolve` | `evolve` | `evolve` | Allow all schema changes for rapid development |
| `QA` | `evolve` | `freeze` | `freeze` | Allow new tables but freeze columns and types for testing |
| `PROD` | `evolve` | `freeze` | `freeze` | Strict schema control in production, only new tables allowed |

### Explicit Schema Hints

Define [schemas](https://dlthub.com/docs/general-usage/schema) explicitly for critical tables using [`apply_hints`](https://dlthub.com/docs/general-usage/resource#define-schema):

```python
from dlt.common.schema.typing import TColumnSchema

columns: list[TColumnSchema] = [
    {"name": "id", "data_type": "bigint", "nullable": False},
    {"name": "email", "data_type": "text", "nullable": False},
    {"name": "created_at", "data_type": "timestamp", "nullable": False},
]

resource.apply_hints(columns=columns)
```

### Controlling Nesting

Control how nested data structures are handled:

```python
# Prevent nesting - flatten all data
@dlt.source(max_table_nesting=0)
def my_source():
    pass

# Allow up to 1 level of child tables
@dlt.source(max_table_nesting=1)
def my_source():
    pass
```

## 🔄 Data Transformation Patterns

### Using Transformers

Use [`@dlt.transformer`](https://dlthub.com/docs/general-usage/resource#process-resources-with-dlttransformer) for data transformations within the pipeline:

```python
@dlt.transformer(standalone=True)
def process_files(
    items: Iterator[FileItemDict],
) -> Iterator[TDataItems]:
    """Process files and yield processed records."""
    for item in items:
        with item.open("rb") as file:
            # Process file content
            yield processed_data
```

**Key points**:

- `standalone=True` allows the transformer to be used independently
- Always type hint your inputs and outputs
- Use generators for memory efficiency

### Piping Resources

[Chain resources and transformers](https://dlthub.com/docs/general-usage/resource#feeding-data-from-one-resource-into-another) using the pipe operator:

```python
# Extract files
files = filesystem(bucket_url=url, file_glob=pattern)

# Apply transformation
processed_data = files | read_and_transform()

# Add incremental loading
final_resource = processed_data.apply_hints(
    incremental=dlt.sources.incremental("modification_date"),
)
```

### Metadata Enrichment

Enrich your data with metadata for better observability:

```python
item["_dlt_metadata"] = {
    "source_file": file_obj["file_name"],
    "ingestion_timestamp": datetime.now(tz=timezone.utc),
    "file_size_bytes": file_obj["size_in_bytes"],
    "pipeline_run_id": pipeline.current_run_id,
}
```

**Recommended metadata fields**:

- `_dlt_metadata.source_file`: Original filename
- `_dlt_metadata.ingestion_timestamp`: When the data was ingested
- `_dlt_metadata.file_size_bytes`: Size of source file
- `_dlt_metadata.file_checksum`: SHA256 hash for deduplication

## ⚡ Performance Optimization

### File Formats

Choose the appropriate [loader file format](https://dlthub.com/docs/dlt-ecosystem/file-formats):

- **Parquet** (recommended): Best for structured data, columnar storage, good compression
- **JSONL**: Best for semi-structured or nested data
- **CSV**: Avoid unless required by destination

```python
pipeline.run(
    data=source,
    loader_file_format="parquet",  # or "jsonl"
)
```

### Controlling In-Memory Buffers

`dlt` maintains in-memory buffers when writing intermediary files during extract and normalize stages. You can [control buffer sizes](https://dlthub.com/docs/reference/performance#controlling-in-memory-buffers) to optimize memory usage and performance. The buffer size specifies how many data items are held in memory before being written to disk.

**Configure via `dlt.config` in your configuration**:

```python
import dlt

# Set buffer size for both extract and normalize stages
dlt.config["data_writer.buffer_max_items"] = 50000

# Control file rotation (write new file after threshold)
dlt.config["data_writer.file_max_bytes"] = 128000000  # 128 MB
```

**Example from production connectors**:

See how this is implemented in:

- [`adobe_analytics_dlt/config.py`](https://dev.azure.com/dglecom/DataHub/_git/PENG-data-ingest-framework?version=GBmain&path=/prefect/connectors/adobe_analytics_dlt/config.py)
- [`bigquery_emarsys/config.py`](https://dev.azure.com/dglecom/DataHub/_git/PENG-data-ingest-framework?version=GBmain&path=/prefect/connectors/bigquery_emarsys/config.py)

**Key configuration parameters**:

- `buffer_max_items`: Number of items buffered before writing (default: 5000). Higher values = better performance but more memory usage.
- `file_max_bytes`: Maximum file size before rotation (default: unlimited). Enables parallelization for large datasets.
- `file_max_items`: Maximum items per file before rotation. Useful for controlling load package granularity.

!!! tip "Performance Tuning"
    - **Increase buffers** for high-throughput pipelines with sufficient memory (50,000+ items)
    - **Enable file rotation** (`file_max_bytes`, `file_max_items`) to parallelize normalize and load stages
    - **Default buffers (5000)** are conservative for IoT/constrained environments

### Using Arrow/PyArrow for Data Processing

**Always prefer Arrow/PyArrow over Pandas** for data processing in `dlt` pipelines. Arrow provides:

- **Better performance**: Columnar format with zero-copy reads
- **Lower memory footprint**: Efficient memory representation
- **Native `dlt` integration**: Direct support for Arrow tables
- **Compatibility**: Works seamlessly with [:simple-snowflake: Snowflake](data_loading.md) and [:simple-apacheparquet: Parquet](https://dlthub.com/docs/dlt-ecosystem/file-formats/parquet)

!!! important "Mandatory: Enable `dlt` Metadata Columns"
    When using Arrow/PyArrow with [:simple-apacheparquet: Parquet](https://dlthub.com/docs/dlt-ecosystem/file-formats/parquet), you **must** enable `dlt` metadata columns for data lineage tracking. See the [Data Loading documentation](data_loading.md#snowflake-specific-configuration) for configuration details and the [`dlt` Arrow documentation](https://dlthub.com/docs/dlt-ecosystem/verified-sources/arrow-pandas#add-_dlt_load_id-and-_dlt_id-to-your-tables) for more information.

**Example implementation** from [`adobe_analytics_dlt/utils.py`](https://dev.azure.com/dglecom/DataHub/_git/PENG-data-ingest-framework?version=GBmain&path=/prefect/connectors/adobe_analytics_dlt/utils.py):

??? example "Using `pyarrow` to process data"

    ```python
    import pyarrow as pa
    from pyarrow import csv as pv

    def process_tsv_file(
        tsv_file: IO[Any],
        file_obj: FileItemDict,
        columns: list[TColumnSchema],
    ) -> Iterator[pa.Table]:
        """Process TSV file using PyArrow for efficient parsing."""
        pyarrow_schema = create_pyarrow_schema(columns)

        read_options = pv.ReadOptions(
            column_names=column_names,
            encoding="iso-8859-1",
        )
        parse_options = pv.ParseOptions(delimiter="\t", quote_char=False)
        convert_options = pv.ConvertOptions(
            column_types=pyarrow_schema,
            strings_can_be_null=True,
        )

        # Read in chunks for memory efficiency
        with pv.open_csv(
            tsv_file,
            read_options=read_options,
            parse_options=parse_options,
            convert_options=convert_options,
        ) as reader:
            for next_chunk in reader:
                if next_chunk is None:
                    break
                batch = pa.Table.from_batches([next_chunk])

                # Enrich with metadata columns
                batch = batch.append_column("file_name", pa.array([file_obj["file_name"]] * batch.num_rows))

                yield batch
    ```

**Why Arrow over Pandas**:

- Pandas converts data to Python objects → high memory overhead
- Arrow keeps data in columnar format → efficient for `dlt` and Snowflake
- Arrow streaming → process large files without loading entirely into memory
- Arrow native types → better compatibility with database types

### Chunk Size and Parallelization

Adjust chunk size for optimal performance:

```python
@dlt.resource
def my_resource():
    # Process data in chunks
    for chunk in chunked_data(chunk_size=10000):
        yield chunk
```

### Limiting Data in Development

Always limit the amount of data processed in non-production environments:

```python
if config.env != "PROD":
    logger.warning(f"Environment: {config.env}, limiting to {config.max_items} items")
    resource = resource.add_limit(max_items=config.max_items)
```

## 🛡️ Error Handling and Resilience

### Logging

Use [:simple-prefect: Prefect's](orchestration.md) logger for consistent logging:

```python
from prefect import get_run_logger

logger = get_run_logger()
logger.info("Processing started")
logger.warning("Unusual condition detected")
logger.error("Operation failed")
```

### Pipeline State Cleanup

Clean up pipeline state in integration test mode:

```python
def cleanup_pipeline(pipeline: dlt.Pipeline) -> None:
    """Clean up pipeline state and drop schema after integration tests."""
    logger = get_run_logger()

    if config.integration_test_mode:
        logger.info("Cleaning up pipeline state...")
        pipeline.drop()
```

### Retry Strategy

`dlt` automatically handles retries for transient failures. Configure retry behavior via [:simple-prefect: Prefect](orchestration.md):

```python
@task(retries=3, retry_delay_seconds=60)
def extract_data():
    """Extract with automatic retries."""
    pass
```

## 🔄 Refresh Mode and Backfilling

### Refresh Mode

Support [refresh mode](https://dlthub.com/docs/general-usage/pipeline#refresh-pipeline-data-and-state) for reprocessing data. The `refresh` parameter allows you to reset parts or all of your sources, enabling full or partial data reloads without manually dropping tables or state.

**Available refresh modes**:

- **`drop_sources`**: Drops all tables and pipeline state for the source being processed. This is like running the pipeline for the first time. Schema history is erased for the selected sources.
- **`drop_resources`**: Drops only the tables and state for specific resources (when using `source.with_resources(...)`). Source-level state keys are preserved. Schema history for affected sources is erased.
- **`drop_data`**: Truncates tables (keeps schema) and resets resource state, including incremental cursors. Data is fully reloaded from the `initial_value`. Schema remains unmodified.

**Implementation example**:

```python
from dlt.common.pipeline import TRefreshMode

pipeline_args = {
    "data": source,
    "schema_contract": schema_contract,
}

if config.refresh_mode:
    pipeline_args["refresh"] = config.refresh_mode  # "drop_sources", "drop_resources", "drop_data"

pipeline.run(**pipeline_args)
```

**How refresh mode works** (example with `drop_sources`):

1. `dlt` collects tables to drop by examining the schema
2. Removes pipeline state associated with the source
3. Resets the schema for the source
4. Executes `extract` and `normalize` steps (creates fresh state and schema)
5. Drops collected tables from staging and regular dataset
6. Removes schema from [:simple-snowflake: destination's](data_loading.md) `_dlt_version` table
7. Executes `load` step normally (tables re-created with fresh data)

**Usage scenarios**:

- **`drop_sources`**: Full pipeline refresh, schema changes, or data quality issues requiring complete reload
- **`drop_resources`**: Selective resource refresh when only specific tables need reprocessing
- **`drop_data`**: Reset incremental state for historical backfills while preserving schema structure

!!! tip "Production Safety"
    `dlt` only modifies your destination if extract and normalize steps succeed. All modifications (schema, state) are discarded on failure, ensuring safe refresh operations.

## 📂 Pipeline Directory Management

Always set the [pipeline working directory](https://dlthub.com/docs/general-usage/pipeline#pipeline-working-directory) based on environment. Each pipeline stores extracted files, load packages, inferred schemas, execution traces, and [pipeline state](https://dlthub.com/docs/general-usage/state) in a local filesystem folder.

**Why separate by environment**: We organize pipeline working directories by environment (`DEV`, `QA`, `PROD`) to maintain **isolated `dlt` state** for each environment. This ensures:

- **Independent state tracking**: Each environment has its own incremental state, preventing conflicts
- **Schema isolation**: Schema evolution in `DEV` doesn't affect `PROD`
- **Safe testing**: You can test refresh modes or schema changes in `QA` without impacting production state
- **Parallel execution**: Multiple environments can run simultaneously without state corruption

**Implementation**:

```python
from pathlib import Path
from dlt.common.pipeline import get_dlt_pipelines_dir

# Separate state directory per environment
pipelines_dir = str(Path(get_dlt_pipelines_dir()) / config.env)
logger.info(f"Setting pipelines directory: {pipelines_dir}")

pipeline = dlt.pipeline(
    pipeline_name="my_pipeline",
    destination="snowflake",
    dataset_name=config.dataset_name,
    pipelines_dir=pipelines_dir,  # e.g., ~/.dlt/pipelines/DEV/my_pipeline
    dev_mode=config.dev_mode,
)
```

This creates directories like:

- `~/.dlt/pipelines/DEV/my_pipeline/` for `DEV` environment
- `~/.dlt/pipelines/QA/my_pipeline/` for `QA` environment
- `~/.dlt/pipelines/PROD/my_pipeline/` for `PROD` environment

See the [`dlt` documentation on state](https://dlthub.com/docs/general-usage/state) for more details on how pipeline state is persisted and managed.

## 🧪 Testing Considerations

### Integration Test Mode

Support integration test mode in your [connector](connector_structure.md) to enable automated testing with real source and [:simple-snowflake: destination](data_loading.md) systems. Integration tests validate the entire ETL pipeline including:

- **Source connectivity**: Verifying credentials and API access
- **Data extraction**: Testing actual data retrieval from source systems
- **Schema validation**: Ensuring extracted data matches expected schema
- **Destination loading**: Confirming successful load to Snowflake
- **State management**: Validating incremental state persistence

**Implementation with cleanup**:

```python
if config.integration_test_mode:
    # Use limited data for faster test execution
    resource = resource.add_limit(max_items=100)

    # Clean up after test (drop schema and state)
    cleanup_pipeline(pipeline)
```

**Best practices**:

- Run integration tests in a dedicated test schema/dataset
- Use `integration_test_mode` flag in [configuration](configuration.md) to trigger cleanup
- Always call `cleanup_pipeline()` to avoid test data pollution
- See [Testing Guidelines](testing.md) for full integration test requirements

### Sample Size

Provide a sample size parameter for rapid development and testing in non-production environments. This limits data processing to a manageable subset, reducing execution time and resource consumption during development iterations.

**Implementation**:

```python
if not config.is_prod_env and config.sample_size:
    logger.warning(
        f"Non-production environment ({config.env}). "
        f"Limiting to {config.sample_size} items for testing."
    )
    resource = resource.add_limit(max_items=config.sample_size)
```

**Usage scenarios**:

- **Local development**: Quickly test pipeline logic with minimal data (5-10 items)
- **`QA` environment**: Test with representative sample size (1000-5000 items)
- **Schema validation**: Verify schema inference with small data volumes
- **Debugging**: Isolate issues by processing limited records

**Production behavior**: Always bypass `sample_size` in `PROD` environment to ensure complete data extraction:

```python
@property
def is_prod_env(self) -> bool:
    """Check if environment is production."""
    return self.env == "PROD"
```

See production examples in [`adobe_analytics_dlt`](https://dev.azure.com/dglecom/DataHub/_git/PENG-data-ingest-framework?version=GBmain&path=/prefect/connectors/adobe_analytics_dlt/config.py) and [`bigquery_emarsys`](https://dev.azure.com/dglecom/DataHub/_git/PENG-data-ingest-framework?version=GBmain&path=/prefect/connectors/bigquery_emarsys/config.py) connectors.
