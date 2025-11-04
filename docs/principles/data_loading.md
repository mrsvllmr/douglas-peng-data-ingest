# 📦 Data Loading to [:simple-snowflake: Snowflake](https://dlthub.com/docs/dlt-ecosystem/destinations/snowflake)

This document explains our standardized approach for loading data into [:simple-snowflake: Snowflake](https://dlthub.com/docs/dlt-ecosystem/destinations/snowflake) using [`dlt`](https://dlthub.com/docs/intro) pipelines. Understanding the database and schema targeting strategy is crucial for maintaining consistent data organization across environments.

## 🎯 Overview

Our framework uses environment-aware [:simple-prefect: Prefect](orchestration.md) blocks to route data to the appropriate [:simple-snowflake: Snowflake](https://dlthub.com/docs/dlt-ecosystem/destinations/snowflake) databases based on the [deployment environment](orchestration.md). This ensures data isolation between development, testing, and production workloads while maintaining consistent access patterns.

## 🗄️ Database Targeting Strategy

### Environment-Based Database Routing

We use three target databases depending on the environment:

| Environment | Target Database | Purpose | [:simple-prefect: Prefect](orchestration.md) Block Role |
|------------|----------------|---------|-------------------|
| `DEV` | `DEVELOPMENT` | Personal developer workspaces | Developer's personal credentials |
| `QA` | `STG_DEV` | Quality assurance testing | `S_DEV_PREFECT` |
| Integration Test | `STG_DEV` | Automated [integration tests](testing.md) | `S_DEV_PREFECT` |
| `PROD` | `STG_PRD` | Production data loads | `S_PRD_PREFECT` |

### [:simple-snowflake: Snowflake](https://dlthub.com/docs/dlt-ecosystem/destinations/snowflake) Service User Configuration

All automated [deployments](orchestration.md) (`QA`, integration tests, and `PROD`) use a **Snowflake Service User named `PREFECT`** with appropriate roles assigned based on the environment:

#### S_DEV_PREFECT Role

Used for non-production workloads:

- **`QA` deployments**: Testing data pipelines before production promotion
- **Integration test deployments**: Automated [testing](testing.md) with the `test_*` prefix
- **Target Database**: `STG_DEV`
- **Purpose**: Isolate development and testing from production data

#### S_PRD_PREFECT Role

Used for `PROD` workloads:

- **`PROD` deployments**: Live data ingestion with `_prod` suffix
- **Target Database**: `STG_PRD`
- **Purpose**: Ensure production data integrity and access control

### Developer Local Development

When developing locally using `local_debug_entrypoint.py`:

- **Target Database**: `DEVELOPMENT`
- **Credentials**: Developer's personal Snowflake user account
- **Purpose**: Allow developers to test changes without affecting shared environments

## 🏗️ Schema and Table Organization

The structure of [schemas and tables](https://dlthub.com/docs/general-usage/schema) within the target database depends on the data source characteristics and business requirements. Our framework supports two common patterns:

### Pattern 1: Unified Schema with Country Tables

Used when all data can coexist in a single schema with country identified as part of the table name or as a column value.

#### Example: [`adobe_analytics_dlt`](https://dev.azure.com/dglecom/DataHub/_git/PENG-data-ingest-framework?version=GBmain&path=/prefect/connectors/adobe_analytics_dlt) Connector

The [Adobe Analytics connector](https://dev.azure.com/dglecom/DataHub/_git/PENG-data-ingest-framework?version=GBmain&path=/prefect/connectors/adobe_analytics_dlt) processes data feeds for multiple countries, loading all data into a single schema with separate tables per tenant:

```python
# From adobe_analytics_dlt/main.py
pipeline = dlt.pipeline(
    pipeline_name=f"adobe_analytics_{config.friendly_tenant_id}",
    destination="snowflake",
    dataset_name=config.dataset_name,  # Single schema: "adobe_analytics_dlt"
    pipelines_dir=pipelines_dir,
    dev_mode=config.dev_mode,
    progress="log",
)
```

**Deployment Configuration** (from `prefect.yaml`):

```yaml
deployments:
  - name: copy_adobe_analytics_parfumerie_pd_onl_eur_de_prod
    parameters:
      config:
        dataset_name: "adobe_analytics_dlt"  # Shared schema
        tenant_id: "parfumeriepdonleurde"  # German tenant

  - name: copy_adobe_analytics_parfumerie_pd_onl_eur_fr_prod
    parameters:
      config:
        dataset_name: "adobe_analytics_dlt"  # Shared schema
        tenant_id: "parfumeriepdgonleurfr"  # French tenant
```

**Resulting Snowflake Structure**:

```text
STG_PRD (Database)
└── adobe_analytics_dlt (Schema)
    ├── parfumeriepdonleurde_lookup_data (Table)
    ├── parfumeriepdonleurde_hit_data (Table)
    ├── parfumeriepdgonleurfr_lookup_data (Table)
    ├── parfumeriepdgonleurfr_hit_data (Table)
    └── _dlt_loads (Table)
```

**When to use this pattern**:

- Data volumes are manageable within a single schema
- Cross-country analysis is a common use case
- Simpler permission management at the schema level
- Fewer schemas reduce management overhead

### Pattern 2: Country-Based Schema Separation

Used when data needs to be logically separated by country or region. This pattern is ideal for multi-tenant scenarios where each country represents a distinct data partition.

#### Example: [`bigquery_emarsys`](https://dev.azure.com/dglecom/DataHub/_git/PENG-data-ingest-framework?version=GBmain&path=/prefect/connectors/bigquery_emarsys) Connector

The [Emarsys connector](https://dev.azure.com/dglecom/DataHub/_git/PENG-data-ingest-framework?version=GBmain&path=/prefect/connectors/bigquery_emarsys) loads data from multiple countries, with each country getting its own schema:

```python
# From bigquery_emarsys/main.py
pipeline = dlt.pipeline(
    pipeline_name=config.pipeline_name,  # e.g., "bigquery_emarsys"
    destination="snowflake",
    dataset_name=config.dataset_name,  # e.g., "bigquery_emarsys_de", "bigquery_emarsys_fr"
    pipelines_dir=pipelines_dir,
    dev_mode=config.dev_mode,
    progress="log",
)
```

**Configuration** (from `config.py`):

```python
@dataclass
class BigQueryTable:
    table_name: Literal["email_campaigns", "email_sends", ...]
    project_id: str
    emarsys_tenant_id: str

    def set_schema(self) -> None:
        """Set the schema using project_id and tenant_id."""
        emarsys_tenant_abbr = self.project_id.split("-", 2)[2]
        self.schema = f"emarsys_{emarsys_tenant_abbr}_{self.emarsys_tenant_id}"
```

**Deployment Configuration**:

```yaml
deployments:
  - name: copy_bigquery_de_emarsys_prod
    parameters:
      config:
        dataset_name: "bigquery_emarsys_de"  # German schema
        country: "de"

  - name: copy_bigquery_fr_emarsys_prod
    parameters:
      config:
        dataset_name: "bigquery_emarsys_fr"  # French schema
        country: "fr"
```

**Resulting Snowflake Structure**:

```text
STG_PRD (Database)
├── bigquery_emarsys_de (Schema)
│   ├── email_campaigns (Table)
│   ├── email_sends (Table)
│   └── _dlt_loads (Table)
├── bigquery_emarsys_fr (Schema)
│   ├── email_campaigns (Table)
│   ├── email_sends (Table)
│   └── _dlt_loads (Table)
└── ...
```

**When to use this pattern**:

- Data volumes are large and benefit from schema-level partitioning
- Business logic requires country-level access control
- Each country's data has different retention policies
- Simplifies data governance and compliance (e.g., GDPR)

## :simple-apacheparquet: Parquet as Preferred File Format

Our framework **strongly prefers [:simple-apacheparquet: Parquet](https://dlthub.com/docs/dlt-ecosystem/file-formats/parquet)** as the [loader file format](https://dlthub.com/docs/dlt-ecosystem/file-formats) for [:simple-snowflake: Snowflake](https://dlthub.com/docs/dlt-ecosystem/destinations/snowflake). Parquet offers significant advantages for our use cases:

### Why [:simple-apacheparquet: Parquet](https://dlthub.com/docs/dlt-ecosystem/file-formats/parquet)?

- **Compression**: Better compression ratios reduce storage costs
- **Performance**: Columnar format enables faster queries
- **Type Safety**: Preserves data types accurately
- **[:simple-snowflake: Snowflake](https://dlthub.com/docs/dlt-ecosystem/destinations/snowflake) Native**: Snowflake can read Parquet files efficiently

### Configuring [:simple-apacheparquet: Parquet](https://dlthub.com/docs/dlt-ecosystem/file-formats/parquet) Loading

All [connectors](connector_structure.md) should specify `parquet` as the loader file format:

```python
# From adobe_analytics_dlt/main.py
@task(name="Load Data to Snowflake")
def load_to_snowflake(
    pipeline: dlt.Pipeline,
    source: DltSource,
    config: AdobeAnalyticsConfig,
) -> LoadInfo:
    pipeline_args = {
        "data": source,
        "schema_contract": config.snowflake_config.schema_contract,
        "loader_file_format": "parquet",  # ✅ Preferred format
    }

    if config.refresh_mode:
        pipeline_args["refresh"] = config.refresh_mode

    return pipeline.run(**pipeline_args)
```

### Exception: JSONL for Complex Nested Structures

Use [`jsonl`](https://dlthub.com/docs/dlt-ecosystem/file-formats/jsonl) format when:

- Data contains deeply nested JSON structures that [:simple-apacheparquet: Parquet](https://dlthub.com/docs/dlt-ecosystem/file-formats/parquet) can't represent efficiently
- Source data is already in JSON format and transformation overhead is high
- [:simple-snowflake: Snowflake](https://dlthub.com/docs/dlt-ecosystem/destinations/snowflake) VARIANT columns are the intended target

#### Example: [`message_broker_dlt`](https://dev.azure.com/dglecom/DataHub/_git/PENG-data-ingest-framework?version=GBmain&path=/prefect/connectors/message_broker_dlt) Connector

```python
# From message_broker_dlt/main.py
@task()
def load_to_snowflake(
    pipeline: dlt.Pipeline,
    source: DltSource,
    config: MessageBrokerConfig,
) -> LoadInfo:
    pipeline_args = {
        "data": source,
        "schema_contract": config.snowflake_config.schema_contract,
        "loader_file_format": "jsonl",  # ⚠️ Exception for nested JSON
        "write_disposition": config.snowflake_config.write_disposition,
    }

    return pipeline.run(**pipeline_args)
```

## 🔧 [:simple-snowflake: Snowflake](https://dlthub.com/docs/dlt-ecosystem/destinations/snowflake)-Specific Configuration

### Keep Staged Files

We **enable** the [`keep_staged_files`](https://dlthub.com/docs/dlt-ecosystem/destinations/snowflake#data-loading) option to retain staged files after successful loads. This provides an audit trail and enables recovery if needed.

**Configuration** (from [`config.py`](configuration.md)):

```python
def model_post_init(self, _: dict | None = None) -> None:
    """Set `dlt` configuration parameters after model initialization."""
    dlt.config["runtime.log_level"] = log_level
    dlt.config["data_writer.buffer_max_items"] = 50000
    dlt.config["data_writer.file_max_bytes"] = 128000000  # 128 MB
    dlt.config["normalize.parquet_normalizer.add_dlt_id"] = True
    dlt.config["normalize.parquet_normalizer.add_dlt_load_id"] = True
    dlt.config["destination.snowflake.use_vectorized_scanner"] = True
    dlt.config["load.delete_completed_jobs"] = self.delete_completed_jobs
```

**In `secrets.toml` or environment variables**:

```toml
[destination.snowflake]
keep_staged_files = true
```

!!! important "Mandatory: Add `dlt` Metadata Columns"
    When using [:simple-apacheparquet: Parquet](https://dlthub.com/docs/dlt-ecosystem/file-formats/parquet) with Arrow/PyArrow (see [Data Ingestion guidelines](data_ingestion.md#using-arrowpyarrow-for-data-processing)), it is **mandatory** to enable `dlt` metadata columns (`_dlt_load_id` and `_dlt_id`) for data lineage tracking:

    ```python
    dlt.config["normalize.parquet_normalizer.add_dlt_id"] = True
    dlt.config["normalize.parquet_normalizer.add_dlt_load_id"] = True
    ```

    These columns provide:

    - **`_dlt_load_id`**: Tracks which load operation added the row (minimal overhead, added during extract stage)
    - **`_dlt_id`**: Unique identifier for each row (added during normalize stage, requires file reprocessing)

    Without these metadata columns, you cannot trace data lineage or track load operations. See the [`dlt` documentation on Arrow metadata](https://dlthub.com/docs/dlt-ecosystem/verified-sources/arrow-pandas#add-_dlt_load_id-and-_dlt_id-to-your-tables) for more details.

### Vectorized Scanner for [:simple-apacheparquet: Parquet](https://dlthub.com/docs/dlt-ecosystem/file-formats/parquet)

Enable the [vectorized scanner](https://dlthub.com/docs/dlt-ecosystem/destinations/snowflake#snowflake-configuration) when using Parquet to improve load performance:

```python
# In config.py
dlt.config["destination.snowflake.use_vectorized_scanner"] = (
    self.snowflake_config.use_vectorized_scanner
)
```

This leverages [:simple-snowflake: Snowflake's](https://dlthub.com/docs/dlt-ecosystem/destinations/snowflake) optimized [:simple-apacheparquet: Parquet](https://dlthub.com/docs/dlt-ecosystem/file-formats/parquet) processing engine.

## 🏷️ Column Hints

[Column hints](https://dlthub.com/docs/general-usage/resource#define-schema) guide `dlt`'s [schema generation](https://dlthub.com/docs/general-usage/schema) and help [:simple-snowflake: Snowflake](https://dlthub.com/docs/dlt-ecosystem/destinations/snowflake) optimize storage and query performance.

### Primary Keys and Clustering

Define primary keys and cluster columns to improve query performance:

```python
@dlt.resource(
    name="email_campaigns",
    primary_key="campaign_id",
    columns={
        "campaign_id": {"data_type": "bigint"},
        "created_at": {"data_type": "timestamp"},
        "country_code": {"data_type": "text"},
    }
)
def email_campaigns_resource():
    ...
```

### Type Hints for Complex Data

Specify data types explicitly when `dlt`'s inference might be incorrect:

```python
from dlt.common.schema.typing import TColumnSchema

def get_columns(tsv_filename: str) -> list[TColumnSchema]:
    """Return column schemas for Adobe Analytics TSV files."""
    return [
        {"name": "hit_time_gmt", "data_type": "bigint"},
        {"name": "date_time", "data_type": "timestamp"},
        {"name": "event_list", "data_type": "text"},
        {"name": "post_product_list", "data_type": "text"},
    ]
```

**Example from [`adobe_analytics_dlt`](https://dev.azure.com/dglecom/DataHub/_git/PENG-data-ingest-framework?version=GBmain&path=/prefect/connectors/adobe_analytics_dlt)**:

```python
# From adobe_analytics_dlt/main.py
lookup_files_pipe = [list(lookup_files)[-1]] | extract_tar_files

for resource in lookup_files_pipe:
    tsv_filename = resource["filename"]
    base_name = tsv_filename.replace(".tsv", "")

    processed_resource = [resource] | process_tsv_content(
        columns=get_columns(tsv_filename),  # ✅ Apply column hints
    )
    renamed_resource = processed_resource.with_name(
        f"{base_name}",
    )
```

## 🏷️ Query Tagging

Implement [query tagging](https://dlthub.com/docs/dlt-ecosystem/destinations/snowflake#query-tagging) to track data lineage and monitor [:simple-snowflake: Snowflake](https://dlthub.com/docs/dlt-ecosystem/destinations/snowflake) resource usage by pipeline.

### Query Tag Format

Use the following format for [query tags](https://dlthub.com/docs/dlt-ecosystem/destinations/snowflake#query-tagging) to enable tracking:

```toml
[destination.snowflake]
query_tag = '{{"source":"{source}", "resource":"{resource}", "table": "{table}", "load_id":"{load_id}", "pipeline_name":"{pipeline_name}"}}'
```

**Placeholders**:

- `{source}`: Name of the `dlt` source (schema name)
- `{resource}`: Name of the resource being loaded
- `{table}`: Target table name
- `{load_id}`: Unique load identifier from `dlt`
- `{pipeline_name}`: Name of the [:simple-prefect: Prefect](orchestration.md) flow

**Benefits**:

- Track which pipeline loaded which data
- Monitor resource usage by connector
- Audit data lineage for compliance
- Debug performance issues

## 🔗 Additional Resources

### [`dlt`](https://dlthub.com/docs/intro) Documentation

- [Snowflake Destination Guide](https://dlthub.com/docs/dlt-ecosystem/destinations/snowflake)
- [Snowflake Destination Capabilities](https://dlthub.com/docs/dlt-ecosystem/destinations/snowflake#destination-capabilities)
- [Parquet File Format](https://dlthub.com/docs/dlt-ecosystem/file-formats/parquet)
- [Arrow/Pandas with `dlt`](https://dlthub.com/docs/dlt-ecosystem/verified-sources/arrow-pandas)
- [Arrow Metadata Columns](https://dlthub.com/docs/dlt-ecosystem/verified-sources/arrow-pandas#add-_dlt_load_id-and-_dlt_id-to-your-tables)
- [Column Hints](https://dlthub.com/docs/general-usage/schema#tables-and-columns)
- [Query Tagging](https://dlthub.com/docs/dlt-ecosystem/destinations/snowflake#query-tagging)

### [:simple-snowflake: Snowflake](https://docs.snowflake.com) Documentation

- [Snowflake Stages](https://docs.snowflake.com/en/user-guide/data-load-internal-stage)
- [Parquet File Loading](https://docs.snowflake.com/en/user-guide/data-load-bulk-parquet)
- [Query Tags](https://docs.snowflake.com/en/sql-reference/parameters#query-tag)
- [Clustering Keys](https://docs.snowflake.com/en/user-guide/tables-clustering-keys)

### Internal Documentation

- [Configuration Management](configuration.md)
- [Data Ingestion Patterns](data_ingestion.md)
- [Orchestration with Prefect](orchestration.md)
- [Testing Guidelines](testing.md)
- [Connector Structure](connector_structure.md)

---

**Remember**: Consistent database and schema targeting ensures data isolation, simplifies access control, and enables smooth promotion through environments. Always verify your connector's target database matches the intended environment before deploying!
