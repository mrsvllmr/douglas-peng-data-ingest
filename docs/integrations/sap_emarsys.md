# :simple-sap: SAP Emarsys

Ingests :simple-sap: **SAP Emarsys** marketing engagement data from SAP-hosted :simple-googlebigquery: **BigQuery** projects into :simple-snowflake: **Snowflake** for cross-channel analytics, customer intelligence, and campaign reporting. Data is exported from BigQuery as Snappy-compressed Parquet files via native `EXPORT DATA` statements, staged in Google Cloud Storage, and loaded with [dlt](https://dlthub.com) using a per-table pipeline approach.

!!! warning "Legacy connector: `bigquery_emarsys`"
    The connector `prefect/connectors/bigquery_emarsys` is the **legacy predecessor** of this connector and is currently still deployed. It will be **deprecated and phased out** as soon as all `dbt` lineages that depend on its Snowflake tables (`STG_PRD.BIGQUERY_EMARSYS_*`) are migrated to the new schemas produced by this connector (`STG_PRD.SAP_EMARSYS_*`). Do not use the legacy connector for new pipelines or deployments.

## Overview

| Property | Value |
|----------|-------|
| **Source System** | :simple-sap: **SAP Emarsys** via :simple-googlebigquery: **BigQuery** (`sap-od-emadglprod<country>`) |
| **Destination** | :simple-snowflake: **Snowflake** `STG_PRD.SAP_EMARSYS_<COUNTRY>` |
| **Connector Type** | Ingest |
| **Technology** | BigQuery `EXPORT DATA`, GCS Parquet, dlt filesystem source, :simple-prefect: **Prefect** |
| **Schedule (PROD)** | `45 0 * * *` – 00:45 Europe/Berlin daily |
| **Schedule (QA)** | `0 10 * * *` – 10:00 Europe/Berlin daily |
| **Countries** | 14: DE, AT, FR, IT, NL, CH, BE, PL, CZ, SK, ES, LT, HU, RO |
| **Deployments** | 28 total: 14 PROD + 14 QA (one per country per environment) |

## Purpose & Business Context

:simple-sap: **SAP Emarsys** is Douglas's primary marketing automation platform, managing email, push, SMS, in-app, and web-push campaigns across 14 European markets. Each country operates as a dedicated :simple-sap: **SAP Emarsys** tenant hosted in a separate :simple-googlebigquery: **BigQuery** project (`sap-od-emadglprod<country>`). Raw engagement data — sends, opens, clicks, bounces, and revenue attribution — lives in BigQuery under schemas controlled by SAP; this connector is the bridge that brings that data into the Douglas :simple-snowflake: **Snowflake** warehouse.

### SAP Open Data Views

The ingested tables are [SAP Emarsys Open Data Views](https://help.sap.com/docs/SAP_EMARSYS/f8e2fafeea804018a954a8857d9dfff3/fdf4944274c110148201c1cecff38fcd.html?locale=en-US) — **read-only** :simple-googlebigquery: BigQuery views provisioned by SAP into each customer's BigQuery project. SAP follows the naming convention `emarsys_<customer>_<suite account ID>` for the dataset containing these standard views (e.g. `emarsys_emadglprodde_790603410` for the German tenant). The connector resolves this dataset schema automatically from the `project_id` and `emarsys_tenant_id` mapping in configuration.

**Editable data views** — tables that Douglas manages directly for enrichment and upload use cases — live in a separate `editable_dataset` dataset within the same :simple-googlebigquery: BigQuery project. The six custom/editable tables (`automation_programs`, `contact_list_mapping`, etc.) are read from this dataset rather than the read-only Open Data schema.

SAP Open Data also provisions a dedicated Cloud Storage bucket per customer, named `client_bucket_<customer>` (e.g. `client_bucket_sap-od-emadglprodde`). This bucket is the staging area used for both SAP-managed import/export operations and, in this connector, the destination of BigQuery `EXPORT DATA` jobs before dlt reads the exported Parquet files.

!!! info "SAP Open Data documentation"
    See the [SAP Emarsys Open Data reference](https://help.sap.com/docs/SAP_EMARSYS/f8e2fafeea804018a954a8857d9dfff3/fdf4944274c110148201c1cecff38fcd.html?locale=en-US) for the full catalogue of available views, their schemas, and update frequencies.

The data feeds marketing performance dashboards, CRM lifecycle analyses, attribution models, and retention reporting consumed by teams across Douglas markets. Given the volume and the cross-country consistency requirements, each country runs as an independent deployment on the same schedule, reducing blast radius and keeping per-market data pipelines isolated.

This connector replaced the legacy `bigquery_emarsys` connector (and before that, an older SQLAlchemy-based extraction path). Dropping SQLAlchemy eliminates driver and type-adapter complexity and delegates heavy lifting to BigQuery's native `EXPORT DATA` — which handles Parquet serialisation, Snappy compression, and GCS staging natively at scale.

## How It Works

### Data Flow

```
SAP Emarsys BigQuery Project (sap-od-emadglprod<country>)
        │  BigQuery EXPORT DATA → GCS (Snappy Parquet)
        ▼
GCS bucket: gs://client_bucket_<project>/<table_name_with_tenant_id>/<run_id>/*.parquet
        │  dlt filesystem source (read_parquet, incremental on modification_date)
        ▼
dlt pipeline (one per table)
        │  write_disposition: merge / append / replace
        ▼
Snowflake STG_PRD.SAP_EMARSYS_<COUNTRY>.<table_name>
        │  MAX(cursor_field) → persisted to dlt pipeline state
        ▼
dlt state stored back to Snowflake (pipeline.sync_destination)
```

For each configured table the connector runs the following steps sequentially:

1. **Create pipeline** – A dedicated dlt pipeline is created named `{pipeline_name}_{table_name}` (e.g. `sap_emarsys_de_email_sends`). Each table has its own pipeline, its own state, and its own Snowflake schema slot.
2. **Restore state** – `pipeline.sync_destination()` pulls the last known pipeline state from the Snowflake `_dlt_pipeline_state` table, giving the connector the export cursor persisted in the previous run.
3. **Resolve cursor** – The export cursor (`last_export_cursor`) is read from the dlt pipeline state, stored under the `gcs_parquet_source` source and the table's resource namespace. If no state is found, `initial_value` is used as the fallback. If `refresh_mode` is set (`drop_data`, `drop_resources`, or `drop_sources`) or `end_value` is configured, the persisted cursor is intentionally ignored at this step and `initial_value` is used as the lower bound instead — see [Refresh Modes & Cursor Resolution](#refresh-modes--cursor-resolution) and [Stateless Backfills with `end_value`](#stateless-backfills-with-end_value).
4. **Export to GCS** – `export_table_to_gcs` (defined in `source.py`, called from `process_table` in `main.py`) builds and runs a BigQuery `EXPORT DATA` statement. It writes `SELECT * FROM <table>` (optionally filtered by `cursor_field >= cursor_value`) to `gs://{bucket}/{table_name_with_tenant_id}/{run_id}/*.snappy.parquet` using Snappy Parquet format. The `GcpCredentials` block is loaded once per table in `process_table`; its built-in `get_client()` method provides the BigQuery client, while `service_account_info` is passed to the dlt filesystem source for GCS reads.
5. **Load via dlt** – A dlt filesystem source points to the run-specific GCS directory, reads the Parquet files in chunks (`parquet_chunksize` rows at a time), and loads them into :simple-snowflake: **Snowflake** with the table's configured write disposition. When `refresh_mode` is set, `pipeline.run(refresh=...)` performs the actual destination and state reset (dropping tables, resources, or full source state as requested) at this step — *after* the export cursor was already resolved in step 3.
6. **Persist cursor** – During resource extraction (step 5), a per-item mapper function (`_persist_cursor_state`) is applied to each batch or row of data flowing from GCS through the dlt pipeline. For each item containing the cursor field, the mapper computes `MAX(cursor_field)` and updates `dlt.current.resource_state()["last_export_cursor"]` atomically if the new value is higher than the currently stored one. This approach persists the maximum cursor value **during extraction**. **Cursor persistence is skipped when `end_value` is set**, so stateless backfills never advance the incremental cursor for regular runs.

All tables in a deployment run sequentially. If a table fails, the error is logged and the connector continues to the next table. After all tables are processed, a single `PrefectException` is raised listing all failed tables — ensuring the flow run is marked failed in :simple-prefect: **Prefect** while still completing as many tables as possible.

### Architecture

- **:simple-prefect: Prefect Flow & per-table orchestration** (`copy_sap_emarsys_to_snowflake`, `process_table`): `prefect/connectors/sap_emarsys/main.py`
- **BigQuery export task & dlt source** (`export_table_to_gcs`, `gcs_parquet_source`): `prefect/connectors/sap_emarsys/source.py`
- **State Helpers**: `prefect/connectors/sap_emarsys/state.py`
- **Configuration Models**: `prefect/connectors/sap_emarsys/config.py`
- **Prefect Block Registration**: `prefect/connectors/sap_emarsys/blocks.py`
- **Deployment**: `prefect/connectors/sap_emarsys/prefect.yaml`
- **Utilities**: `prefect/connectors/sap_emarsys/utils.py`

### Key Features

- ✅ **One dlt pipeline per table** – isolated state, independent retries, and separate cursor tracking per table
- ✅ **BigQuery-native export** – `EXPORT DATA` handles serialisation, compression, and GCS staging without any custom driver layer
- ✅ **Two-level cursor strategy** – export cursor (`last_export_cursor`) bounds the BigQuery `WHERE` clause for the business window; `modification_date` on the dlt filesystem source is a safety net against re-processing stale GCS files on retries
- ✅ **Stateless backfills via `end_value`** – set an exclusive upper bound on the export cursor for point-in-time re-exports without advancing the normal incremental state
- ✅ **Three refresh modes** – `drop_data`, `drop_resources`, and `drop_sources` all trigger pre-run cursor bypass and the real dlt destination/state reset inside `pipeline.run(refresh=...)`
- ✅ **Run-specific GCS paths** – each run writes to `gs://{bucket}/{table}/{run_id}/`, so the filesystem source lists only the current run's files and never re-processes earlier exports
- ✅ **Synthetic row hash for merge** – tables without a natural primary key use a SHA-256 hash of all non-dlt columns as a stable merge key (`_row_hash`), computed deterministically across runs
- ✅ **Per-table error isolation** – table failures are caught, logged, and accumulated; the remaining tables in the deployment continue processing
- ✅ **Schema evolution with freeze** – new tables are auto-created (`tables: evolve`) but existing column definitions and data types are protected (`columns: freeze`, `data_type: freeze`)
- ✅ **Per-item cursor tracking** – the export cursor is persisted atomically during extraction via a per-item mapper function applied to each batch of data, making cursor updates efficient.
- ✅ **State persistence to Snowflake** – dlt state (including the cursor persisted by the mapper) is synced back to :simple-snowflake: **Snowflake** on every run via `pipeline.sync_destination()`, making state durable across container restarts
- ✅ **Dynamic run names** – the flow run is named `{pipeline_name}-{env}` (e.g. `sap_emarsys_de-PROD`) and each per-table task run is named `process-{table_name}`, providing precise traceability in the :simple-prefect: **Prefect** UI
- ✅ **Task-level retries** – `export_table_to_gcs` retries up to 3 times (10 s backoff); `load_to_snowflake` retries up to 2 times (5 s backoff)
- ✅ **Teams failure alerts** – flow-level `on_failure` and `on_crashed` hooks send MS Teams notifications with user mentions
- ✅ **Split incremental loading** – when enabled, `pipeline.run()` is called in a loop so very large GCS exports are processed in item-bounded batches rather than a single long-running call; the batch size is configurable per table via `split_loading_max_items` and `files_per_page`, and files are always processed in ascending `modification_date` order (see [Split Incremental Loading](#split-incremental-loading))

## Design Decisions

### One dlt Pipeline Per Table

Each table gets its own `dlt.pipeline(...)` instance rather than sharing one pipeline across all tables in a deployment. This provides:

- **Isolated state**: the cursor for `email_sends` cannot accidentally block or be overwritten by `email_opens`
- **Independent retries**: if one table fails, re-running only that table resets only its pipeline state
- **Cleaner load logs**: each pipeline emits its own load info and metrics without mixing table results

The pipeline is named `{pipeline_name}_{table_name}` (e.g. `sap_emarsys_de_email_sends`) and stored in an environment-scoped subdirectory so DEV and PROD pipelines never share state even on the same host.

### Two-Level Cursor Strategy

The connector uses two independent cursor mechanisms that both need to pass for a file to be processed:

1. **Export cursor** (`last_export_cursor`) — stored in dlt resource state (path: `sources.gcs_parquet_source.resources.<table_name>.last_export_cursor`), used to build the BigQuery `WHERE cursor_field >= value` clause. Controls the primary incremental window. **This cursor is updated atomically by a per-item mapper during resource extraction**, not post-load, following the dlt pattern of embedding transformation logic into resource pipelines.
2. **Filesystem `modification_date` incremental** — applied to the dlt filesystem resource. If the same GCS directory is ever scanned twice (e.g. due to a task-level retry), this cursor prevents the same files from being re-processed.

Because `last_export_cursor` lives inside dlt resource state and is managed by the mapper during extraction, dlt refresh modes (`drop_resources`, `drop_sources`) will reset it as part of the normal refresh handling inside `pipeline.run(refresh=...)`. The `modification_date` cursor is a safety net only for GCS files; it is unrelated to the business-data window controlled by `last_export_cursor`.

The per-item mapper uses PyArrow's vectorized `pc.max()` function for RecordBatch inputs (negligible overhead) and dict key lookup for dict rows. Updates are conditional — the state is only written if the candidate value is higher than the currently stored cursor, minimizing state churn and keeping dlt state lean.

A re-run that hits the same `run_id` path (due to a task-level retry) will skip already-processed files automatically via the `modification_date` cursor, without requiring any manual cleanup.

### Refresh Modes & Cursor Resolution

`refresh_mode` accepts three values: `drop_data`, `drop_resources`, and `drop_sources`. All three are passed directly to `pipeline.run(refresh=...)`, which performs the actual Snowflake table drop or state reset.

!!! warning "Pre-run cursor bypass for refresh modes"
    There is a deliberate ordering constraint in `process_table`: the export cursor is **read from pipeline state before `pipeline.run(refresh=...)` is called**. This means that when any `refresh_mode` is set, the connector intentionally ignores the persisted `last_export_cursor` during BigQuery export cursor resolution (step 3) and uses `initial_value` instead.

    **Why**: dlt resets the destination state *inside* `pipeline.run(refresh=...)`. If the connector read the stored cursor before that call and used it for the BigQuery `EXPORT DATA` WHERE clause, the export would still select only the incremental slice — defeating the purpose of the refresh. By bypassing the persisted cursor before the run, the full historical window from `initial_value` is exported to GCS, and dlt then resets the destination as requested.

    The actual destination and state reset (table drops, state clearing) still happens inside `pipeline.run(refresh=...)` as documented by dlt — the pre-run bypass only affects which cursor value is sent to BigQuery.

### Stateless Backfills with `end_value`

`end_value` on a `BigQueryExportTable` defines an **exclusive upper bound** for the export cursor, following the same semantics as dlt's `incremental end_value`:

- **Lower bound**: `initial_value` (or no lower bound if `initial_value` is not set)
- **Upper bound**: `end_value` (exclusive)
- **Persisted cursor ignored**: when `end_value` is set, `last_export_cursor` from pipeline state is not used — the run always starts from `initial_value`
- **No new cursor written**: `store_data_cursor` skips persistence when `end_value` is set, so a backfill run never advances the incremental cursor used by regular daily runs

`end_value` operates on the **business/export cursor** (the `cursor_field` column in the Emarsys table). It has no effect on the `modification_date` safety-net cursor that operates on GCS file timestamps.

### Empty-Run Behaviour

`pipeline.run()` is called even when BigQuery exported zero rows (empty Parquet set). This is intentional:

- Maintains consistent load metadata and dlt load IDs in :simple-snowflake: **Snowflake**
- Keeps `_dlt_pipeline_state` updated and the state timestamp current
- Avoids special-casing empty results in downstream monitoring

### Merge Without a Natural Key (`_row_hash`)

Several Emarsys tables lack a stable natural primary key (e.g. `client_snapshots`, `client_updates`). For these tables in `merge` mode, a SHA-256 hash of all non-dlt columns is computed and added as `_row_hash`. The hash is computed with sorted keys and `json.dumps(default=str)` for deterministic serialisation; `_dlt_id` and `_dlt_load_id` are always excluded so the value remains stable across runs. Rows with identical business content always produce the same hash, enabling idempotent upserts without a natural key.

The implementation uses two focused helpers:

- **`compute_row_hash(record)`** — accepts a single row as a `Mapping[str, object]` and returns the hex digest. This is the stable single-row API; all existing dict callers are unaffected.
- **`append_row_hash_to_record_batch(batch)`** — accepts a `pa.RecordBatch` (the native output of `read_parquet` with `use_pyarrow=True`) and returns a new batch with the `_row_hash` column appended. It converts the batch to row mappings via `RecordBatch.to_pylist()` and delegates hashing to `compute_row_hash()`, guaranteeing identical output for the same business content regardless of whether the input is dict-like or Arrow-native.

The resource-level `_add_row_hash` dispatcher in `source.py` selects the correct helper based on the runtime item type, keeping `gcs_parquet_source` agnostic to whether `use_pyarrow` is enabled or not.

### `contact_list_mapping` Date Cursor

The `contact_list_mapping` table uses a date-only cursor field (`contact_list_execution_date`) rather than a datetime. The connector detects this table by name and formats the cursor value as `YYYY-MM-DD` in both the BigQuery `WHERE` clause and state storage, while all other tables use `YYYY-MM-DD HH:MM:SS`.

### Split Incremental Loading

By default `load_to_snowflake` makes a single `pipeline.run()` call per table. For tables with very large GCS exports this can result in a single Prefect task loading an impractically large amount of data in one go, with no intermediate checkpointing.

When `split_incremental_loading: true`, the connector switches to a batch loop:

1. **Files sorted by `modification_date` ascending** – the dlt filesystem resource is configured with `row_order="asc"` so the oldest files are always processed first. This is essential for the loop to make forward progress through the export — without an explicit order, dlt may return files in arbitrary order and the incremental cursor would not advance monotonically.
2. **Batch size controlled by `files_per_page` × `split_loading_max_items`** – both are configured per `BigQueryExportTable`:
   - `files_per_page` (default `100`) — the number of GCS files yielded in each page by the `filesystem` resource. Tables that export a few large Parquet files should use a smaller value (e.g. `5–10`) so each page contains a manageable data volume.
   - `split_loading_max_items` (default `10`) — the maximum number of pages processed per `pipeline.run()` call, applied via `add_limit(max_items=split_loading_max_items)` on the top-level `filesystem` resource **before** the `read_parquet` transformer pipe. Each call therefore loads at most `files_per_page × split_loading_max_items` files.
3. **Loop until empty** – after each call, `load_info.is_empty` is checked. When no new files remain, the loop exits and `load_to_snowflake` returns the last `LoadInfo`.
4. **State is persisted between iterations** – the `modification_date` incremental cursor is updated by dlt after each `pipeline.run()` call. On the next iteration the filesystem resource skips already-processed files and picks up from where it left off.
5. **`refresh_mode` applied only on the first iteration** – when both `split_incremental_loading` and `refresh_mode` are set, the destination reset is included in the first `pipeline.run()` call only.

!!! note "Why `add_limit` must go on the top-level resource"
    dlt prints a warning and ignores `add_limit` when applied to a transformer (the `read_parquet` step). The limit must be set on the `filesystem` resource *before* the `| read_parquet(...)` pipe — which is exactly where the connector applies it inside `gcs_parquet_source`.

!!! note "Split loading is disabled by default"
    `split_incremental_loading` defaults to `false`. Standard daily runs export a modest number of files per country and do not require batching. Enable it selectively for initial backfills, large historical re-loads, or tables whose single-run data volume strains memory or timeouts.

!!! note "`modification_date` ordering is always applied"
    The filesystem resource always uses `row_order="asc"` on the `modification_date` incremental. This ensures correct split loading behaviour when enabled, and also guarantees deterministic file ordering for regular (non-split) runs.

## Configuration

### Top-Level: `BigqueryEmarsysConfig`

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `pipeline_name` | `str` | `"sap_emarsys"` | Base name; table name is appended per pipeline |
| `dataset_name` | `str` | `"sap_emarsys"` | Snowflake schema / dlt dataset name |
| `env` | `"DEV"` \| `"QA"` \| `"PROD"` | *(required)* | Execution environment |
| `bigquery_config` | `BigQueryExportSource` | *(required)* | BigQuery source settings |
| `snowflake_config` | `SnowflakeDestination` | *(required)* | Snowflake destination settings |
| `refresh_mode` | `"drop_data"` \| `"drop_resources"` \| `"drop_sources"` \| `null` | `null` | Passed to `pipeline.run(refresh=...)`. Also controls pre-run cursor resolution — see [Refresh Modes & Cursor Resolution](#refresh-modes--cursor-resolution). |
| `dev_mode` | `bool` | `false` | dlt dev mode — resets pipeline state between runs |
| `integration_test_mode` | `bool` | `false` | Drops created Snowflake schema after run. CI use only. |
| `dlt_performance` | `DltPerformanceConfig` | See below | Worker counts, buffer sizes, and Parquet chunk settings |
| `log_level` | `str` | `"INFO"` | dlt runtime log level |
| `delete_completed_jobs` | `bool` | `true` | Remove completed dlt load job files from the staging area after a successful run |
| `split_incremental_loading` | `bool` | `false` | When `true`, `pipeline.run()` is called in a loop until no new GCS files remain. Batch size per iteration is `files_per_page × split_loading_max_items` (both configured per table). See [Split Incremental Loading](#split-incremental-loading). |
| `teams_webhook_url` | `str` | `""` | MS Teams Incoming Webhook URL for failure alerts |
| `teams_user_mentions` | `list` | `[]` | Users to mention in failure alerts |

### BigQuery Source: `BigQueryExportSource`

| Parameter | Type | Description |
|-----------|------|-------------|
| `project_id` | `str` | BigQuery project ID (e.g. `sap-od-emadglprodde`) |
| `gcs_export_bucket` | `str` | GCS bucket name (e.g. `client_bucket_sap-od-emadglprodde`) |
| `bigquery_location` | `str` | BigQuery job location. Default `"EU"` |
| `bigquery_source_block` | `str` | Prefect `GcpCredentials` block name |
| `schema_contract` | `dict` | dlt schema contract (e.g. `{tables: evolve, columns: freeze, data_type: freeze}`) |
| `tables` | `list[BigQueryExportTable]` | List of table configurations |

### Table Configuration: `BigQueryExportTable`

| Parameter | Type | Description |
|-----------|------|-------------|
| `table_name` | `str` | Emarsys table name (see [Supported Tables](#supported-tables)) |
| `write_disposition` | `"append"` \| `"merge"` \| `"replace"` | dlt write disposition |
| `cursor_field` | `str \| null` | Column used for incremental WHERE filter. `null` = full export |
| `initial_value` | `datetime \| null` | Cursor fallback for first run (ISO 8601 string in YAML) |
| `end_value` | `datetime \| null` | Exclusive upper bound for the export cursor. Used for stateless backfill windows — see [Stateless Backfills with `end_value`](#stateless-backfills-with-end_value). `null` = normal incremental run |
| `cursor_value_format` | `"datetime"` \| `"date"` | Datetime (default) or date-only cursor formatting |
| `primary_key` | `str \| list[str] \| null` | Natural primary key for merge. `null` → `_row_hash` is used |
| `file_extension` | `str` | Extension for exported Parquet files. Default `".snappy.parquet"`. Used in both `EXPORT DATA` URI and filesystem glob. |
| `files_per_page` | `int` | Number of GCS files yielded per page by the `filesystem` resource. Default `100`. Tables with large files should use a smaller value (e.g. `5–10`) to bound per-iteration data volume. |
| `split_loading_max_items` | `int` | Maximum pages processed per `pipeline.run()` call when `split_incremental_loading` is enabled. Default `10`. Files per iteration ≈ `files_per_page × split_loading_max_items`. |

### Snowflake Destination: `SnowflakeDestination`

| Parameter | Type | Description |
|-----------|------|-------------|
| `snowflake_destination_block` | `str` | Prefect `SnowflakeConnector` block name (e.g. `snowflake-emarsys-de-connector-prd`) |

### Performance: `DltPerformanceConfig`

| Parameter | Default | Description |
|-----------|---------|-------------|
| `extract_workers` | `5` | dlt extract parallelism |
| `extract_max_parallel_items` | `20` | Max items buffered during extract |
| `normalize_workers` | `1` | dlt normalize workers |
| `load_workers` | `20` | dlt load parallelism (Snowflake PUT threads) |
| `buffer_max_items` | `5000` | In-memory buffer before flushing to staging files |
| `parquet_chunksize` | `1000` | Rows per chunk when reading exported Parquet files |
| `use_pyarrow` | `true` | Use PyArrow engine when reading Parquet files (passed as `use_pyarrow` to `read_parquet`) |
| `use_vectorized_scanner` | `true` | Enable Arrow-based vectorized Snowflake scanner |

### Environment-Specific Parameter Defaults

=== "Production"
    ```yaml
    # Default for most incremental tables
    write_disposition: merge
    cursor_field: partitiontime
    initial_value: "2024-01-01T00:00:00Z"

    schema_contract:
      tables: evolve
      columns: freeze
      data_type: freeze

    dlt_performance:
      load_workers: 20
      buffer_max_items: 5000
      use_vectorized_scanner: true
      parquet_chunksize: 1000
    ```

=== "QA"
    ```yaml
    # QA uses merge with a later initial_value to reduce data volume
    write_disposition: merge
    cursor_field: partitiontime
    initial_value: "2026-01-01T00:00:00Z"

    schema_contract:
      tables: evolve
      columns: freeze
      data_type: freeze

    dlt_performance:
      load_workers: 20
      buffer_max_items: 5000
      use_vectorized_scanner: true
      parquet_chunksize: 1000
    ```

!!! note "PROD vs QA write disposition"
    Both Production and QA deployments use **`merge`** on `partitiontime`. QA uses a later `initial_value` to keep the QA dataset small and speed up validation runs.

    Individual tables can override the default — for example, `automation_programs` uses `replace` in both environments because it is a small reference dataset with no reliable cursor.

### Authentication

Both BigQuery and GCS use the **same Prefect `GcpCredentials` block** (`bigquery_source_block`). The block holds the service account JSON payload. For each table, `process_table` in `main.py` calls two convenience methods on `config.bigquery_config`:

- `get_client()` – returns an authenticated BigQuery client (wraps `GcpCredentials.load(...).get_bigquery_client(project=...)`)
- `get_credentials()` – returns GCS credentials as a dictionary (wraps `GcpCredentials.load(...).service_account_info.get_secret_value()`)

The BigQuery client is passed to `export_table_to_gcs`, while the credentials dict is passed to `gcs_parquet_source` for dlt filesystem operations. No manual credential construction or duplicate block fetches are needed.

Snowflake credentials are loaded from a Prefect `SnowflakeConnector` block (`snowflake_destination_block`) and injected as `DESTINATION__SNOWFLAKE__CREDENTIALS_*` environment variables consumed by dlt.

**Required service account permissions (BigQuery):**

- `bigquery.jobs.create` on the project
- `bigquery.tables.export` on the Emarsys dataset
- `storage.objects.create` on the GCS export bucket

## Deployments

Each of the 14 country markets has two :simple-prefect: **Prefect** deployments — one for PROD and one for QA — following the naming convention `copy_emarsys_<country>_{prod,qa}`.

| Country | PROD Deployment | QA Deployment | BigQuery Project |
|---------|----------------|---------------|-----------------|
| 🇩🇪 Germany | `copy_emarsys_de_prod` | `copy_emarsys_de_qa` | `sap-od-emadglprodde` |
| 🇦🇹 Austria | `copy_emarsys_at_prod` | `copy_emarsys_at_qa` | `sap-od-emadglprodat` |
| 🇫🇷 France | `copy_emarsys_fr_prod` | `copy_emarsys_fr_qa` | `sap-od-emadglprodfr` |
| 🇮🇹 Italy | `copy_emarsys_it_prod` | `copy_emarsys_it_qa` | `sap-od-emadglprodit` |
| 🇳🇱 Netherlands | `copy_emarsys_nl_prod` | `copy_emarsys_nl_qa` | `sap-od-emadglprodnl` |
| 🇨🇭 Switzerland | `copy_emarsys_ch_prod` | `copy_emarsys_ch_qa` | `sap-od-emadglprodch` |
| 🇧🇪 Belgium | `copy_emarsys_be_prod` | `copy_emarsys_be_qa` | `sap-od-emadglprodbe` |
| 🇵🇱 Poland | `copy_emarsys_pl_prod` | `copy_emarsys_pl_qa` | `sap-od-emadglprodpl` |
| 🇨🇿 Czech Republic | `copy_emarsys_cz_prod` | `copy_emarsys_cz_qa` | `sap-od-emadglprodcz` |
| 🇸🇰 Slovakia | `copy_emarsys_sk_prod` | `copy_emarsys_sk_qa` | `sap-od-emadglprodsk` |
| 🇪🇸 Spain | `copy_emarsys_es_prod` | `copy_emarsys_es_qa` | `sap-od-emadglprodes` |
| 🇱🇹 Lithuania | `copy_emarsys_lt_prod` | `copy_emarsys_lt_qa` | `sap-od-emadglprodlt` |
| 🇭🇺 Hungary | `copy_emarsys_hu_prod` | `copy_emarsys_hu_qa` | `sap-od-emadglprodhu` |
| 🇷🇴 Romania | `copy_emarsys_ro_prod` | `copy_emarsys_ro_qa` | `sap-od-emadglprodro` |

## Snowflake Tables

### Schemas

Each country writes to its own Snowflake schema: `STG_PRD.SAP_EMARSYS_<COUNTRY>` (e.g. `STG_PRD.SAP_EMARSYS_DE` for Germany, `STG_DEV.SAP_EMARSYS_DE` in the dev environment). The schema is determined by the `SnowflakeConnector` Prefect block configured for each deployment.

### Supported Tables

The connector supports ~60 Emarsys tables across two categories:

**Custom / Editable tables** – customer-managed tables in the `editable_dataset` :simple-googlebigquery: BigQuery dataset (part of the SAP Open Data project), no tenant ID suffix:

| Table | Description | Default Mode |
|-------|-------------|-------------|
| `automation_programs` | Automation programme definitions | `replace` (no cursor) |
| `contact_list_mapping` | Contact list execution records | `merge` |
| `customer_id_mappings` | Customer identity mapping records | `merge` |
| `Direct_Mail_Campaigns_Optilyz` | Optilyz direct mail campaigns | `merge` |
| `Direct_Mail_Not_Send` | Direct mail suppression records | `replace` |
| `Direct_Mail_Sends` | Direct mail send records | `replace` |

**Standard Emarsys tables** – :simple-sap: SAP Open Data Views from the `emarsys_<tenant_abbr>_<tenant_id>` :simple-googlebigquery: BigQuery dataset (e.g. `emarsys_emadglprodde_790603410`); table names include the tenant ID suffix (e.g. `email_sends_790603410`):

| Table | Description |
|-------|-------------|
| `automation_node_executions` | Automation node step execution events |
| `client_snapshots` | Contact attribute snapshots |
| `client_updates` | Contact attribute change events |
| `contents` | Campaign content versions |
| `email_bounces` | Email bounce events |
| `email_campaign_categories` | Email campaign category definitions |
| `email_campaigns` / `email_campaigns_v2` | Email campaign metadata |
| `email_cancels` | Email send cancellation events |
| `email_clicks` | Email link click events |
| `email_complaints` | Email spam complaint events |
| `email_opens` | Email open events |
| `email_sends` | Email send events |
| `email_unsubscribes` | Email unsubscribe events |
| `engagement_events` | Generic engagement event stream |
| `external_events` | External trigger events |
| `inapp_audience_changes` | In-app audience segment changes |
| `inapp_campaigns` / `inapp_clicks` / `inapp_views` | In-app campaign events |
| `inbox_campaigns` / `inbox_campaigns_v2` | Inbox campaign metadata |
| `inbox_not_sends` / `inbox_sends` / `inbox_tag_changes` | Inbox delivery events |
| `push_campaigns` / `push_campaigns_v2` | Push campaign metadata |
| `push_custom_events` / `push_not_sends` / `push_opens` / `push_sends` | Push delivery events |
| `revenue_attribution` | Revenue attribution records |
| `session_categories` / `session_purchases` / `session_views` / `sessions` | Session analytics |
| `si_contacts` / `si_purchases` | Smart Insight contact and purchase data |
| `sms_campaigns` / `sms_clicks` / `sms_send_reports` / `sms_sends` / `sms_unsubscribes` | SMS channel events |
| `wallet_campaigns` / `wallet_passes` | Wallet/pass campaign events |
| `web_push_campaigns` / `web_push_campaigns_v2` | Web push campaign metadata |
| `web_push_clicks` / `web_push_custom_events` / `web_push_not_sends` / `web_push_sends` | Web push delivery events |

!!! note "Not all tables are enabled for every country"
    The table list in each deployment's `prefect.yaml` is the authoritative source. Some tables (e.g. `sessions`, `wallet_*`) are commented out for countries where they are not in use.

### dlt Metadata Columns

Every table loaded via dlt receives two additional columns:

| Column | Type | Description |
|--------|------|-------------|
| `_dlt_load_id` | `VARCHAR` | dlt load package identifier — links to `_dlt_loads` table |
| `_dlt_id` | `VARCHAR` | Unique row identifier assigned by dlt |

Merge-mode tables additionally have:

| Column | Type | Description |
|--------|------|-------------|
| `_row_hash` | `VARCHAR` | SHA-256 hash of all non-dlt columns; used as merge key when no natural primary key is defined |

## Error Handling & Monitoring

### Table-Level Failures

Individual table failures do not abort the flow. The connector catches all exceptions per table, logs the traceback, and continues to the next table. After processing all tables, a `PrefectException` is raised with the list of failed tables. The :simple-prefect: **Prefect** flow run is marked `FAILED` and a Teams notification is sent.

To retry only failed tables without re-running successful ones, re-deploy with a configuration containing only the failed table(s) and the appropriate `initial_value`/cursor to resume from.

### Common Errors

!!! warning "BigQuery authentication failure"
    **Symptom**: `google.auth.exceptions.DefaultCredentialsError` or `403 Permission Denied` in the Prefect task log.

    **Cause**: The `GcpCredentials` Prefect block (`bigquery_source_block`) contains an expired or revoked service account key, or the key lacks the required BigQuery/GCS permissions.

    **Resolution**: Rotate the service account key, update the Prefect block, and re-run.

!!! warning "Snowflake authentication failure"
    **Symptom**: `snowflake.connector.errors.DatabaseError: 250001` in the dlt load step.

    **Cause**: The `SnowflakeConnector` Prefect block (`snowflake_destination_block`) has an expired private key or the role lacks warehouse/schema access.

    **Resolution**: Verify the Snowflake credentials block and confirm the Prefect role has `USAGE` on the warehouse and `CREATE TABLE` on the target schema.

!!! warning "Schema contract violation"
    **Symptom**: dlt raises `SchemaContractViolation: columns freeze` during the load step.

    **Cause**: SAP added a new column to an Emarsys table that doesn't exist in the :simple-snowflake: **Snowflake** schema yet. With `columns: freeze`, dlt rejects the unknown column to protect downstream consumers.

    **Resolution**: Evaluate the new column. If it should be ingested, temporarily set `columns: evolve` in the deployment parameters, run once to add the column, then revert to `freeze`.

!!! warning "GCS export bucket missing or inaccessible"
    **Symptom**: `google.api_core.exceptions.NotFound` or `403 Forbidden` during the BigQuery EXPORT DATA job.

    **Cause**: The `gcs_export_bucket` does not exist or the service account lacks `storage.objects.create` on the bucket.

    **Resolution**: Verify the bucket name in `prefect.yaml` and confirm the service account has write access.

### Monitoring

- **:simple-prefect: Prefect UI**: Each country deployment appears as a separate flow run. Check the task-level logs for per-table export durations, BigQuery job IDs, and dlt load info.
- **Snowflake `_dlt_loads` table**: Each successful pipeline run inserts a row into `_dlt_loads` in the target schema, providing an audit trail of load timestamps and statuses.
- **Teams alerts**: Failure and crash notifications are sent automatically to the configured webhook with user mentions.

## Usage Examples

### Triggering a Deployment Manually

```bash
# Trigger Germany PROD
prefect deployment run "copy_sap_emarsys_to_snowflake/copy_emarsys_de_prod"

# Trigger Germany QA
prefect deployment run "copy_sap_emarsys_to_snowflake/copy_emarsys_de_qa"
```

### Checking Recent Flow Runs

```bash
prefect flow-run ls --limit 10 --flow-name copy_sap_emarsys_to_snowflake
```

### Querying Snowflake for Load History

```sql
-- Check recent load packages for Germany email sends
SELECT load_id, schema_name, status, inserted_at
FROM stg_prd.sap_emarsys_de._dlt_loads
ORDER BY inserted_at DESC
LIMIT 20;

-- Count rows loaded today
SELECT COUNT(*) AS rows_loaded_today
FROM stg_prd.sap_emarsys_de.email_sends
WHERE _dlt_load_id IN (
    SELECT load_id
    FROM stg_prd.sap_emarsys_de._dlt_loads
    WHERE inserted_at >= CURRENT_DATE
);
```

### Resetting a Table Cursor (Force Full Re-load)

To force a full re-export of a single table, set `refresh_mode: drop_data` (or `drop_resources` / `drop_sources` for a broader reset) in the deployment parameters. Because `refresh_mode` triggers the pre-run cursor bypass, the connector will use `initial_value` as the lower bound and dlt will reset the destination inside `pipeline.run(refresh=...)`. Revert `refresh_mode` to `null` after the backfill completes.

For a bounded historical window without resetting destination state, use `end_value` instead — this exports from `initial_value` up to (but not including) `end_value` and leaves the incremental cursor untouched. See [Stateless Backfills with `end_value`](#stateless-backfills-with-end_value).

Alternatively, remove the persisted state by querying and deleting the relevant row in `_dlt_pipeline_state`.

!!! warning "State mutation"
    Modifying pipeline state directly in :simple-snowflake: **Snowflake** (`_dlt_pipeline_state`) is an advanced operation. Always take a backup of the affected row first.

## Related Documentation

- [Standard Integration Pattern](../other/sip.md)
- [dlt Style Guide](../style_guides/dlt.md)
- [Prefect Orchestration](../devops/prefect.md)
- [dlt documentation – filesystem source](https://dlthub.com/docs/dlt-ecosystem/verified-sources/filesystem)
- [:simple-sap: SAP Emarsys Open Data – view reference](https://help.sap.com/docs/SAP_EMARSYS/f8e2fafeea804018a954a8857d9dfff3/fdf4944274c110148201c1cecff38fcd.html?locale=en-US)
