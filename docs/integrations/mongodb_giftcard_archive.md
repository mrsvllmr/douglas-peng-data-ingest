# :simple-mongodb: MongoDB Gift Card Archive

Ingests the **CRM CAS Gift Card Archive** from a MongoDB legacy system into :simple-snowflake: **Snowflake** for analytics and reporting. Documents are extracted via PyMongo, serialized as JSONL, and loaded with [dlt](https://dlthub.com) using a per-collection pipeline approach.

## Overview

| Property | Value |
|----------|-------|
| **Source System** | MongoDB (`CRM_CAS_GiftCardArchive`) |
| **Destination** | :simple-snowflake: **Snowflake** `STG_PRD.mongodb_giftcard_archive` |
| **Connector Type** | Ingest |
| **Technology** | PyMongo, [dlt](https://dlthub.com), :simple-prefect: **Prefect 3.3.7+** |
| **Flow Name** | `copy_mongodb_giftcard_archive_to_snowflake` |
| **Deployments** | 3 total: `test_`, `_qa`, `_prod` (all manual/ad-hoc) |

!!! warning "One-Time Historical Data Migration"
    This connector was designed as a **one-time historical sync** to backfill MongoDB gift card data that was migrated from the legacy MongoDB system to the [Epay](../epay) platform. The deployments are triggered **manually as needed** and are not scheduled for regular recurring runs. Once all historical data has been successfully migrated, this connector may be archived or repurposed for other MongoDB data sources.

## Purpose & Business Context

The **CRM CAS Gift Card Archive** was a MongoDB-based legacy system holding historical gift card records of the Douglas CRM platform. When the gift card system was migrated to the **Epay** platform, the historical records needed to be preserved for analytics and audit purposes but remained inaccessible outside of MongoDB.

This connector bridges that gap by ingesting the historical gift card data from MongoDB into :simple-snowflake: **Snowflake** using the [dlt verified MongoDB source](https://dlthub.com/docs/dlt-ecosystem/verified-sources/mongodb). Once loaded, the data becomes queryable in :simple-snowflake: **Snowflake**, where it can be joined with customer, order, and campaign data for loyalty analytics, historical reporting, and regulatory compliance.

### Future Extensions

While originally designed as a one-time migration, this connector is built to be **extensible without code changes**: if additional MongoDB data sources become available for ingestion, new collections can be added by simply inserting entries into the `collections` list in deployment parameters. Each collection gets its own isolated dlt pipeline with independent state tracking, making it easy to scale to multiple MongoDB sources when needed.

## How It Works

### Data Flow

```
MongoDB (CRM_CAS_GiftCardArchive)
        │  PyMongo cursor — chunked reads (chunk_size documents per batch)
        │  ObjectId, Decimal128, Timestamp → compatible types
        ▼
dlt @resource (max_table_nesting=0, JSONL staging)
        │  write_disposition: replace (default)
        ▼
dlt pipeline (one per collection: mongodb_giftcard_archive_<collection>)
        │  Snowflake destination, dataset: mongodb_giftcard_archive
        ▼
Snowflake STG_PRD.mongodb_giftcard_archive.<collection_name_lowercase>
```

1. **Authentication**: A `MongoDbCredentials` :simple-prefect: **Prefect** block stores individual connection components (protocol, username, password, host, app_name). The `get_connection_url()` method in `MongoSourceConfig` constructs the final connection URL as `{protocol}://{username}:{password}@{host}/?appName={app_name}`. The password is a `SecretStr` and is never logged.
2. **Extraction**: For each configured collection, PyMongo reads documents in batches of `chunk_size` (default `10 000`). An optional `filter_` and `projection` can narrow the extracted set. In integration test mode, a `limit` cap is applied per collection.
3. **BSON Conversion**: All MongoDB BSON types (`ObjectId`, `Decimal128`, `Timestamp`, `Regex`, etc.) are converted to compatible Python types via `convert_mongo_objs()` before dlt processes them, ensuring safe JSONL serialization for arbitrarily nested documents.
4. **Nested Document Handling**: `max_table_nesting=0` is applied per collection via the dlt `@resource` decorator, ensuring nested fields remain as JSON columns rather than being normalized into separate tables.
5. **Loading**: Each collection is loaded through its own dlt pipeline named `{pipeline_name}_{collection_name}` (e.g. `mongodb_giftcard_archive_Card`). All pipelines use `loader_file_format="jsonl"` to safely handle nested MongoDB document structures.
6. **Manual Triggering**: All deployments (test, QA, PROD) are triggered manually via the Prefect UI or CLI. There are no scheduled recurring runs, as this is a one-time historical migration.

### Architecture

- **:simple-prefect: Prefect Flow**: `main.py` – orchestrates collection processing, error handling, and Snowflake credentials setup
- **dlt Resource Layer**: `mongodb.py` – exposes `@dlt.source mongodb()` and `@dlt.resource mongodb_collection()` wrapping `collection_documents()`
- **PyMongo Integration**: `utils.py` – `CollectionLoader` and related loader classes with BSON type conversion, chunked reads, parallel loading support, and optional Apache Arrow format
- **Configuration Models**: `config.py` – `MongoGiftCardArchiveConfig`, `MongoSourceConfig`, `MongoCollectionConfig`, `DltPerformanceConfig`
- **Prefect Blocks**: `blocks.py` – `MongoDbCredentials` (component-based) and `SnowflakeConnector` definitions
- **Deployment**: `prefect.yaml` – three deployments (test, QA, PROD) with distinct environments
- **Utilities**: `utils.py` – PyMongo client setup, BSON type conversion, schema cleanup

### Key Features

- ✅ **One dlt pipeline per collection** – independent state, isolated partial failures, and clean per-collection load logs
- ✅ **Component-based MongoDB credentials** – `MongoDbCredentials` block stores protocol, username, password (SecretStr), host, and app_name as separate fields; URL is constructed securely in `get_connection_url()`
- ✅ **JSONL staging with nested document support** – `loader_file_format="jsonl"` preserves nested MongoDB document structures and complex types
- ✅ **Configurable schema normalization** – `max_table_nesting` per collection (default 0) controls whether nested fields are flattened to separate tables or kept as JSON columns
- ✅ **BSON type conversion** – recursive `convert_mongo_objs()` converts MongoDB `ObjectId`, `Decimal128`, `Timestamp`, `Regex`, and other BSON types to compatible Python types, preventing dlt serialization errors
- ✅ **Parallel extraction support** – optional `parallel=true` enables chunked parallel reads via dlt's `@defer` batching
- ✅ **Extensible collection list** – add new collections to the `collections` deployment parameter; no code changes required
- ✅ **Task-level retries** – `process_collection` and `load_to_snowflake` both retry up to 2 times with a 5-second delay
- ✅ **Teams failure alerts** – flow-level `on_failure` and `on_crashed` hooks send MS Teams notifications with user mentions
- ✅ **MongoDB credentials never logged** – the connection URL components are extracted securely; the password is a `SecretStr` and is never materialized in logs

## Configuration

### MongoDbCredentials Prefect Block

The `MongoDbCredentials` block in `blocks.py` stores MongoDB connection credentials as individual components rather than a full connection string:

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `protocol` | `str` | No | `mongodb+srv` | MongoDB protocol: `mongodb` or `mongodb+srv` |
| `db_username` | `str` | Yes | – | MongoDB username for authentication |
| `db_password` | `SecretStr` | Yes | – | MongoDB password (stored as secret, never logged) |
| `host` | `str` | Yes | – | MongoDB host address or cluster name |
| `app_name` | `str` | Yes | – | Application name for MongoDB connection (passed as `appName` query parameter) |
| `database` | `str` | No | `null` | Optional default database name |

The connection URL is constructed by `MongoSourceConfig.get_connection_url()` as:

```
{protocol}://{db_username}:{db_password}@{host}/?appName={app_name}
```

**Example (blocks.py registration)**:

```python
MongoDbCredentials(
    protocol="mongodb+srv",
    db_username="user@example.com",
    db_password=SecretStr("secure_password_here"),
    host="cluster0.example.mongodb.net",
    app_name="mongodb_giftcard_archive",
).save(name="mongodb-giftcard-archive-credentials-prd")
```

### Top-Level: `MongoGiftCardArchiveConfig`

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `pipeline_name` | `str` | `mongodb_giftcard_archive` | Base dlt pipeline name; collection name is appended per pipeline |
| `dataset_name` | `str` | `mongodb_giftcard_archive` | Snowflake schema / dlt dataset name |
| `env` | `"DEV"` \| `"QA"` \| `"PROD"` | *(required)* | Execution environment; controls pipeline state scoping |
| `mongo_config` | `MongoSourceConfig` | *(required)* | MongoDB source connection and collection settings |
| `snowflake_config` | `SnowflakeDestination` | *(required)* | Snowflake destination settings |
| `refresh_mode` | `str \| None` | `null` | Optional dlt refresh strategy (`drop_sources`, `drop_resources`, `drop_data`) |
| `dev_mode` | `bool` | `false` | dlt dev mode — resets pipeline state between runs |
| `integration_test_mode` | `bool` | `false` | When `true`, uses `integration_test_limit` row cap and drops the schema after the run |
| `log_level` | `str` | `ERROR` | dlt internal log level |
| `dlt_performance` | `DltPerformanceConfig` | see below | dlt extraction and load tuning |
| `delete_completed_jobs` | `bool` | `true` | Whether dlt deletes completed staging job files after load |
| `teams_webhook_url` | `str` | `""` | MS Teams webhook URL for failure notifications |
| `teams_user_mentions` | `list` | `[]` | MS Teams users to mention on failure |

### `MongoSourceConfig`

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `mongodb_credentials_block` | `str` | *(required)* | Name of the `MongoDbCredentials` :simple-prefect: **Prefect** block |
| `database` | `str` | `CRM_CAS_GiftCardArchive` | MongoDB database name |
| `collections` | `list[MongoCollectionConfig]` | `[Card]` | Collections to extract |

### `MongoCollectionConfig`

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `collection_name` | `str` | *(required)* | MongoDB collection name |
| `write_disposition` | `str` | `replace` | dlt write disposition (`replace`, `append`, or `merge`) |
| `filter_` | `dict \| None` | `null` | Optional MongoDB query filter document |
| `projection` | `list \| dict \| None` | `null` | Optional MongoDB field projection |
| `limit` | `int \| None` | `null` | Max documents to extract (set per deployment as needed) |
| `max_table_nesting` | `int` | `0` | Maximum nesting level for loaded tables (0 = all nested fields as JSON columns) |
| `schema_contract` | `dict` | all `evolve` | dlt schema contract for tables, columns, and data types |

### `DltPerformanceConfig` (MongoDB-relevant fields)

These are the most commonly tuned parameters for MongoDB extraction and :simple-snowflake: **Snowflake** loading. The full `DltPerformanceConfig` class includes many additional dlt settings (see `config.py`).

| Parameter | Type | Deployment Value | Description |
|-----------|------|------------------|-------------|
| `chunk_size` | `int` | `10000` | Documents fetched per PyMongo cursor batch |
| `parallel` | `bool` | `false` | Enable dlt parallel extraction |
| `data_item_format` | `str` | `object` | Item format passed to dlt (`object` or `arrow`) |
| `load_workers` | `int` | `20` | Parallel :simple-snowflake: **Snowflake** load workers |
| `buffer_max_items` | `int` | `50000` | In-memory dlt buffer size (default: `5000`) |
| `file_max_bytes` | `int \| None` | `128000000` | Max size of each dlt staging file (default: `null`) |

### Authentication

- **MongoDB credentials**: Stored in a :simple-prefect: **Prefect** `MongoDbCredentials` block with component-based fields (protocol, username, password, host, app_name, database). The connection URL is constructed securely in `get_connection_url()` and the password is a `SecretStr` — never exposed in logs or task output. **Note**: All environments (DEV, QA, PROD) point to the same production MongoDB instance (`mongodb-giftcard-archive-credentials-prd`).
- **Snowflake credentials**: Stored in a :simple-prefect: **Prefect** `SnowflakeConnector` block.

| Block Type | DEV/QA Block Name | PROD Block Name |
|------------|------------------|-----------------||
| `MongoDbCredentials` | `mongodb-giftcard-archive-credentials-prd` | `mongodb-giftcard-archive-credentials-prd` |
| `SnowflakeConnector` | `snowflake-giftcard-archive-connector-dev` | `snowflake-giftcard-archive-connector-prd` |

### Environment-Specific Examples

=== "Production"
    ```yaml
    # From prefect.yaml — mongodb_giftcard_archive_prod deployment
    config:
      pipeline_name: mongodb_giftcard_archive
      dataset_name: mongodb_giftcard_archive
      env: PROD
      mongo_config:
        mongodb_credentials_block: mongodb-giftcard-archive-credentials-prd
        database: CRM_CAS_GiftCardArchive
        collections:
          - collection_name: Card
            write_disposition: replace
      snowflake_config:
        snowflake_destination_block: snowflake-giftcard-archive-connector-prd
      refresh_mode: null
      dlt_performance:
        chunk_size: 10000
        parallel: false
        data_item_format: object
        load_workers: 20
        buffer_max_items: 50000
        file_max_bytes: 128000000
    ```

=== "QA"
    ```yaml
    # From prefect.yaml — mongodb_giftcard_archive_qa deployment
    config:
      pipeline_name: mongodb_giftcard_archive
      dataset_name: mongodb_giftcard_archive
      env: QA
      mongo_config:
        mongodb_credentials_block: mongodb-giftcard-archive-credentials-prd
        database: CRM_CAS_GiftCardArchive
        collections:
          - collection_name: Card
            write_disposition: replace
      snowflake_config:
        snowflake_destination_block: snowflake-giftcard-archive-connector-dev
      refresh_mode: null
      dlt_performance:
        chunk_size: 10000
        parallel: false
        data_item_format: object
        load_workers: 20
        buffer_max_items: 50000
        file_max_bytes: 128000000
    ```

=== "Integration Test"
    ```yaml
    # From prefect.yaml — test_mongodb_giftcard_archive deployment
    config:
      pipeline_name: mongodb_giftcard_archive
      dataset_name: mongodb_giftcard_archive
      env: DEV
      dev_mode: true
      integration_test_mode: true
      mongo_config:
        mongodb_credentials_block: mongodb-giftcard-archive-credentials-prd
        database: CRM_CAS_GiftCardArchive
        collections:
          - collection_name: Card
            write_disposition: replace
            limit: 1000
      snowflake_config:
        snowflake_destination_block: snowflake-giftcard-archive-connector-dev
      refresh_mode: null
      dlt_performance:
        chunk_size: 10000
        parallel: false
        data_item_format: object
        load_workers: 20
        buffer_max_items: 50000
        file_max_bytes: 128000000
    ```

## Deployments

All deployments are triggered **manually via Prefect UI or CLI** — there are no scheduled recurring runs.

| Deployment | Environment | Snowflake Target | Trigger | Purpose |
|------------|-------------|------------------|---------|----------|
| `test_mongodb_giftcard_archive` | DEV | `STG_DEV` | Manual | Integration test (1,000-document cap, dev mode, schema dropped after run) |
| `mongodb_giftcard_archive_qa` | QA | `STG_DEV` | Manual | QA validation |
| `mongodb_giftcard_archive_prod` | PROD | `STG_PRD` | Manual | Full production load |

### Manual Deployment Trigger

```bash
# Trigger the integration test deployment
prefect deployment run "mongodb_giftcard_archive/test_mongodb_giftcard_archive"

# Trigger the QA deployment
prefect deployment run "mongodb_giftcard_archive/mongodb_giftcard_archive_qa"

# Trigger the production deployment
prefect deployment run "mongodb_giftcard_archive/mongodb_giftcard_archive_prod"
```

!!! info "No scheduled runs"
    All deployments have `schedules: []` in `prefect.yaml`, as this connector runs manually on an ad-hoc basis for the one-time historical migration.

## Snowflake Tables

All tables land in the `mongodb_giftcard_archive` schema. Table names are derived from the lowercase MongoDB collection name.

### Schema: `STG_PRD.mongodb_giftcard_archive`

| Table | Source Collection | Load Strategy | Description |
|-------|-------------------|---------------|-------------|
| `card` | `Card` | `replace` | All documents from the MongoDB `Card` collection |
| `_dlt_loads` | – | dlt system | dlt load metadata per pipeline run |
| `_dlt_pipeline_state` | – | dlt system | dlt pipeline state (one row per pipeline name) |

### Table: `card`

The `card` table contains one row per gift card document from the MongoDB `Card` collection. The exact column set reflects the MongoDB document schema at the time of the first load and evolves automatically as new fields appear (schema contract: `evolve` on all dimensions by default).

**dlt-managed columns** present in every dlt-loaded table:

| Column | Type | Description |
|--------|------|-------------|
| `_dlt_load_id` | `VARCHAR` | dlt load package identifier |
| `_dlt_id` | `VARCHAR` | dlt unique row identifier (hash of record content) |

**Note on `_id` / ObjectId**: MongoDB `_id` fields of type `ObjectId` are converted to strings by the connector before they reach dlt, so they land as `VARCHAR` in :simple-snowflake: **Snowflake**.

!!! note "Schema is collection-driven"
    The full column list for `card` reflects the live MongoDB document schema and is not documented here. Run `DESCRIBE TABLE stg_prd.mongodb_giftcard_archive.card` in :simple-snowflake: **Snowflake** for the current column inventory.

### Adding More Collections

To ingest an additional MongoDB collection, add an entry to the `collections` list in the deployment parameters — no code changes are needed:

```yaml
collections:
  - collection_name: Card
    write_disposition: replace
  - collection_name: Transaction   # new collection
    write_disposition: replace
```

Each new collection automatically gets its own dlt pipeline (`mongodb_giftcard_archive_Transaction`), its own :simple-snowflake: **Snowflake** table (`transaction`), and independent state tracking.

## Error Handling & Monitoring

### Common Errors

!!! warning "MongoDB Connection Failure"
    **Symptom**: `pymongo.errors.ServerSelectionTimeoutError` or `pymongo.errors.ConnectionFailure` in Prefect task logs.

    **Cause**: The connection URL in the `MongoDbCredentials` block is incorrect, the MongoDB host is unreachable, or network policies block the connection from GKE.

    **Resolution**: Verify the Prefect block content and confirm network connectivity from the connector's Kubernetes namespace.

!!! warning "Missing Prefect Block"
    **Symptom**: `prefect.exceptions.ObjectNotFound` when the flow tries to load a credentials block.

    **Cause**: The block name in `mongodb_credentials_block` or `snowflake_destination_block` does not match an existing Prefect block.

    **Resolution**: Check the block names in Prefect UI or with `prefect block ls` and correct the deployment parameter.

!!! warning "BSON Type Serialization Error"
    **Symptom**: `TypeError: Object of type ObjectId/Decimal128/Timestamp is not JSON serializable` during dlt extraction.

    **Cause**: A BSON type not handled by `convert_mongo_objs()` in `mongodb/helpers.py`, or a new nested field containing an unsupported BSON type.

    **Resolution**: Check the document structure and verify that `convert_mongo_objs` in `helpers.py` covers all BSON types present in the data. Update the converter if new types are discovered.

### Retries

Both `process_collection` and `load_to_snowflake` Prefect tasks are configured with `retries=2` and `retry_delay_seconds=5`. Transient MongoDB cursor timeouts and Snowflake upload errors are automatically retried before the task fails.

### Failure Notifications

On flow failure or crash, a Microsoft Teams notification is sent via the shared `alert.send_msteams_notification` hook. The notification includes the flow run name, environment, and a link to the Prefect UI run.

### Monitoring

- **Prefect UI**: Monitor flow runs and inspect per-collection task logs
- **dlt load metadata**: Query `stg_prd.mongodb_giftcard_archive._dlt_loads` for load status, row counts, and load IDs per run

## Usage Examples

### Running Manually

```bash
# Trigger the integration test deployment (DEV, 1,000-document cap, dev mode)
prefect deployment run "mongodb_giftcard_archive/test_mongodb_giftcard_archive"

# Trigger the QA deployment
prefect deployment run "mongodb_giftcard_archive/mongodb_giftcard_archive_qa"

# Trigger the production deployment
prefect deployment run "mongodb_giftcard_archive/mongodb_giftcard_archive_prod"
```

### Full Reload (drop and replace)

To force a full reload of the `card` table, set `refresh_mode: drop_resources` in the deployment parameters (or pass it at runtime):

```yaml
config:
  refresh_mode: drop_resources
  # ... rest of config unchanged
```

!!! warning "refresh_mode passthrough"
    `refresh_mode` is passed to `pipeline.run(refresh=...)` only when it is explicitly set to a non-`null` value. Setting it to `null` (the default) runs the pipeline without any refresh, preserving existing state and data.

## Related Documentation

- [Standard Integration Pattern](../other/sip.md)
- [dlt Style Guide](../style_guides/dlt.md)
- [Prefect Orchestration](../devops/prefect.md)
- [dlt documentation – MongoDB source](https://dlthub.com/docs/dlt-ecosystem/verified-sources/mongodb)
