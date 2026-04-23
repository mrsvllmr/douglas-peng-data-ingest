# :simple-microsoftazure: ASB Online Couponing

Ingests online couponing events from the **Incentives OC** platform into :simple-snowflake: **Snowflake** for analytics and reporting. Messages are consumed from Azure Service Bus topics via the `azure-servicebus` SDK, enriched with metadata, and loaded using [dlt](https://dlthub.com) with merge deduplication.

## Overview

| Property | Value |
|----------|-------|
| **Source System** | Azure Service Bus (Incentives OC) |
| **Destination** | :simple-snowflake: **Snowflake** `STG_PRD.asb_online_couponing` |
| **Connector Type** | Ingest |
| **Technology** | `azure-servicebus` SDK, dlt, :simple-prefect: **Prefect** |
| **Schedule** | `0 2 * * *` – 02:00 UTC daily (PROD) / `0 1 * * *` – 01:00 UTC daily (QA) |
| **Deployments** | 16 total: 4 PROD, 4 QA, 4 integration test, one per topic per environment |

## Purpose & Business Context

The **Incentives OC** platform publishes coupon and promotion events to Azure Service Bus as customers interact with the online couponing system. These events capture coupon personalizations, coupon lifecycle changes, promotion definitions, and transaction records.

This connector ensures all four event streams land reliably in :simple-snowflake: **Snowflake**, where analytics and data science teams can query them for campaign performance, personalisation effectiveness, and transaction attribution reporting.

Each Service Bus topic is ingested independently on its own schedule, keeping processing isolated and reducing the blast radius of any single topic's failures. The connector uses PEEK_LOCK mode — messages are only permanently removed from the subscription **after** a successful :simple-snowflake: **Snowflake** load, guaranteeing at-least-once delivery with merge deduplication as the safety net.

## How It Works

### Data Flow

```
Azure Service Bus (Incentives-OC-<env>)
        │  PEEK_LOCK + AutoLockRenewer
        ▼
┌─── per-batch loop ────────────────────────────────┐
│                                                    │
│  receive_message_batch()                           │
│         │  JSON parse + metadata enrichment        │
│         │  dead-letter on invalid JSON (PROD only) │
│         ▼                                          │
│     dlt source (JSONL staging, max_table_nesting=0)│
│         │  merge on _message_id                    │
│         ▼                                          │
│  Snowflake STG_PRD.asb_online_couponing.<table>    │
│         │                                          │
│         ▼                                          │
│  complete_messages()  ← PROD only, per batch       │
│                                                    │
└─── repeat until subscription empty ───────────────┘
```

1. **Receive**: The :simple-prefect: **Prefect** `@task` opens a `ServiceBusClient` in `PEEK_LOCK` mode with an `AutoLockRenewer` to prevent lock expiry during long-running loads.
2. **Receive Batch**: Messages are received in a single batch of up to `max_message_count` messages. This is repeated each cycle rather than draining the entire subscription upfront. The loop terminates when Service Bus returns an empty batch (`received_count == 0`). Batches containing only invalid JSON messages (all dead-lettered/skipped) do not stop the loop — polling continues until a genuinely empty batch is returned.
3. **Parse & Enrich**: Each message body is parsed as JSON and stored intact under a `payload` column. Service Bus metadata is captured as top-level typed columns alongside `payload`. In `PROD`, messages with invalid JSON bodies are dead-lettered and skipped. In `DEV` and `QA`, invalid messages are logged as a warning and skipped without being dead-lettered, leaving them on the subscription.
4. **Load**: Enriched records from the current batch are passed to a dlt pipeline using the `merge` write disposition with `_message_id` as the merge key, providing idempotent upserts. Each batch is loaded independently — the pipeline does not accumulate records across batches before loading. Snowflake loads use `jsonl` staging so the nested `payload` value lands as a structured `VARIANT` object instead of an escaped JSON string.
5. **Complete** *(PROD only)*: After each batch loads successfully, that batch's messages are permanently completed immediately — before the next batch is even received. This per-batch settlement means the lock hold window per message equals the time to load one batch only, not the full subscription drain. If a batch load fails, only that batch's messages remain locked and are re-delivered on the next run; all previously completed batches are already settled. In `DEV` and `QA`, this step is skipped entirely — messages remain on the subscription for re-use across multiple runs without re-seeding.

!!! info "Non-destructive DEV/QA runs"
    In `DEV` and `QA` environments, `complete_messages_after_load` defaults to `False`. Messages are received and loaded to :simple-snowflake: **Snowflake** but are **never** completed or dead-lettered, so the subscription retains all its messages between runs. This eliminates the need to manually re-seed non-production topics for repeated testing. To force completion for a specific non-PROD deployment, add `complete_messages_after_load: true` to its parameters in `prefect.yaml`.

### Architecture

- **:simple-prefect: Prefect Flow**: `prefect/connectors/asb_online_couponing/main.py`
- **Service Bus Helpers**: `prefect/connectors/asb_online_couponing/asb.py`
- **Configuration**: `prefect/connectors/asb_online_couponing/config.py`
- **Deployment**: `prefect/connectors/asb_online_couponing/prefect.yaml`

#### Internal Result Types

`asb.py` defines three dataclasses that carry metrics and results through the processing loop. These are implementation details — they don't appear in configuration or logs directly — but are useful context when reading or extending the module.

| Type | Returned by | Purpose |
|------|-------------|---------|
| `BatchResult` | `receive_message_batch()` | Holds enriched records, raw messages, and receive-side metrics (`received_count`, `invalid_json_count`, `dead_lettered_count`) for a single poll cycle. Properties `is_empty` and `has_valid_records` drive loop control; `accepted_count` is used for budget tracking and logging. |
| `CompletionResult` | `complete_messages()` | Holds `completed` and `failed` counts from a single completion pass. |
| `ProcessingStats` | internal to `receive_and_load_messages()` | Accumulates totals across all batches (`processed_batches`, `total_loaded`, `total_completed`, `total_failed_completions`) and emits the final summary log line. |

### Key Features

- ✅ **PEEK_LOCK with AutoLockRenewer** – locks are renewed per batch; since each batch is completed immediately after loading, the lock hold duration equals the time to load one batch only, eliminating `MessageLockLostError` on large subscription backlogs
- ✅ **At-least-once delivery** – messages are completed only after a confirmed successful :simple-snowflake: **Snowflake** load (PROD only)
- ✅ **Per-batch settlement** – messages are completed immediately after each batch loads, so only the current in-flight batch is replayed if a later batch fails
- ✅ **Non-destructive DEV/QA runs** – messages are never completed or dead-lettered in non-production environments, enabling repeated test runs without re-seeding topics
- ✅ **Dead-letter queue** – invalid JSON messages are dead-lettered automatically in PROD, never blocking the pipeline
- ✅ **Merge deduplication** – dlt `merge` write disposition using `_message_id` ensures idempotent re-runs
- ✅ **Structured VARIANT payloads** – Snowflake `jsonl` staging preserves nested payloads as queryable JSON instead of escaped strings
- ✅ **Schema contracts** – PRD/QA schemas freeze columns and data types; DEV schemas fully evolve for development flexibility
- ✅ **Isolated per-topic deployments** – each topic runs as an independent :simple-prefect: **Prefect** flow deployment

### Metadata Enrichment

Every record loaded into :simple-snowflake: **Snowflake** is enriched with the following Service Bus metadata fields. Each record contains these metadata columns alongside a single `payload` column holding the complete original message JSON.

| Field | Type | Description |
|-------|------|-------------|
| `_message_id` | `VARCHAR` | Service Bus message ID — also used as the dlt merge key |
| `_enqueued_time_utc` | `TIMESTAMP_TZ` | UTC timestamp when the message was enqueued |
| `_sequence_number` | `NUMBER` | Monotonically increasing message sequence number |
| `_delivery_count` | `NUMBER` | Number of times the message has been delivered |
| `_enqueued_sequence_number` | `NUMBER` | Sequence number assigned at enqueue time |
| `_application_properties` | `OBJECT` | Application-defined properties dict; bytes keys/values decoded to strings |

### Querying the Payload Column

Since message data is stored as Snowflake `VARIANT`, use the semi-structured accessor syntax to read individual fields:

```sql
SELECT
    _message_id,
    _enqueued_time_utc,
    payload:couponId::string        AS coupon_id,
    payload:status::string          AS status,
    payload:promotionId::string     AS promotion_id
FROM stg_prd.asb_online_couponing.oc_datalake_coupon
WHERE payload:status::string = 'REDEEMED';
```

Refer to the [Snowflake semi-structured data guide](https://docs.snowflake.com/en/user-guide/querying-semistructured) for more accessor patterns including `FLATTEN` for nested arrays.

## Topics and Tables

Each Azure Service Bus topic maps to a dedicated :simple-snowflake: **Snowflake** table within the `asb_online_couponing` schema.

| Azure Service Bus Topic | Snowflake Table | Description |
|-------------------------|-----------------|-------------|
| `oc-coupon-personalization` | `oc_coupon_personalization` | Coupon personalization events per customer |
| `oc-datalake-coupon` | `oc_datalake_coupon` | Coupon lifecycle events (issue, redeem, expire) |
| `oc-datalake-promotion` | `oc_datalake_promotion` | Promotion definition and status events |
| `oc-datalake-transaction` | `oc_datalake_transaction` | Transaction records linked to coupons |

### Service Bus Namespaces per Environment

| Environment | Namespace |
|-------------|-----------|
| DEV | `Incentives-OC-dev` |
| STG (QA) | `Incentives-OC-preprod` |
| PRD | `Incentives-OC-prod` |

**Subscription name**: `datahub-peng-dif` (same across all environments and topics)

## Configuration

### `AsbOnlineCouponingConfig` (top-level)

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `dataset_name` | `str` | *(required)* | dlt dataset name (= Snowflake schema). Always `"asb_online_couponing"`. |
| `table_name` | `str` | *(required)* | Target Snowflake table name (e.g. `"oc_datalake_coupon"`). |
| `env` | `"DEV" | "QA" | "PROD"` | *(required)* | Execution environment. Controls dlt log level. |
| `service_bus_config` | `ServiceBusSource` | *(required)* | Azure Service Bus source settings. |
| `snowflake_config` | `SnowflakeDestination` | *(required)* | Snowflake destination settings. |
| `dev_mode` | `bool` | `false` | dlt dev mode — resets pipeline schema/state between runs. |
| `integration_test_mode` | `bool` | `false` | Drops all created Snowflake objects after the run. CI use only. |
| `max_messages` | `int | None` | `None` | Cap on messages per run. `None` drains the subscription fully. |
| `complete_messages_after_load` | `bool` | `true` for `PROD`, `false` otherwise | Whether to permanently complete messages (and dead-letter invalid JSON) after a successful load. Defaults are environment-aware; explicit override is supported. |
| `truncate_staging_dataset` | `bool` | `false` | Whether to truncate the dlt staging dataset after the load. dlt preserves staging data by default for debugging. Set to `true` in integration tests to avoid schema accumulation in test databases. |
| `refresh_mode` | `str | None` | `None` | Optional dlt pipeline refresh strategy (e.g. `"drop_resources"` for full reload). |

### `ServiceBusSource`

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `connection_string_block_name` | `str` | *(required)* | :simple-prefect: **Prefect** `Secret` block holding the Service Bus connection string. |
| `topic_name` | `str` | *(required)* | Azure Service Bus topic name. |
| `subscription_name` | `str` | `"datahub-peng-dif"` | Topic subscription name. |
| `max_message_count` | `int` | `100` | Controls both the receive batch size (messages fetched per `receive_message_batch()` call) and the load unit size (records passed to dlt per cycle). Smaller values reduce lock hold duration per batch at the cost of more round-trips. |
| `max_wait_time` | `int` | `30` | Seconds to wait for messages before returning an empty batch. |
| `prefetch_count` | `int` | `0` | Number of messages to prefetch. `0` disables prefetching. |
| `max_lock_renewal_duration` | `int` | `300` | Seconds the `AutoLockRenewer` will keep renewing a message lock. |

### `SnowflakeDestination`

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `snowflake_block_name` | `str` | *(required)* | :simple-prefect: **Prefect** `SnowflakeConnector` block name. |
| `schema_contract` | `dict` | *(required)* | dlt schema contract controlling how schema changes are handled. |
| `write_disposition` | `str` | *(required)* | dlt write disposition. Always `"merge"` for this connector. |

### Authentication

- **Service Bus connection strings**: Stored in :simple-prefect: **Prefect** `Secret` blocks named `asb-oc-<topic>-<env>`
    - Examples: `asb-oc-coupon-personalization-prd`, `asb-oc-datalake-coupon-stg`
- **Snowflake credentials**: Stored in :simple-prefect: **Prefect** `SnowflakeConnector` blocks named `snowflake-asb-online-couponing-connector-<env>`
    - Examples: `snowflake-asb-online-couponing-connector-prd`, `snowflake-asb-online-couponing-connector-dev`

### Environment-Specific Examples

=== "Production (oc-datalake-coupon)"
    ```yaml
    # From prefect.yaml — asb_oc_datalake_coupon_prod deployment
    config:
      dataset_name: asb_online_couponing
      table_name: oc_datalake_coupon
      env: PROD
      service_bus_config:
        connection_string_block_name: asb-oc-datalake-coupon-prd
        topic_name: oc-datalake-coupon
        subscription_name: datahub-peng-dif
      snowflake_config:
        snowflake_block_name: snowflake-asb-online-couponing-connector-prd
        schema_contract:
          tables: evolve
          columns: freeze
          data_type: freeze
        write_disposition: merge
    ```

=== "QA (oc-datalake-coupon)"
    ```yaml
    # From prefect.yaml — asb_oc_datalake_coupon_qa deployment
    config:
      dataset_name: asb_online_couponing
      table_name: oc_datalake_coupon
      env: QA
      service_bus_config:
        connection_string_block_name: asb-oc-datalake-coupon-stg
        topic_name: oc-datalake-coupon
        subscription_name: datahub-peng-dif
      snowflake_config:
        snowflake_block_name: snowflake-asb-online-couponing-connector-dev
        schema_contract:
          tables: evolve
          columns: freeze
          data_type: freeze
        write_disposition: merge
    ```

=== "Integration Test"
    ```yaml
    # From prefect.yaml — test_asb_oc_datalake_coupon deployment
    config:
      dataset_name: asb_online_couponing
      table_name: oc_datalake_coupon
      env: DEV
      dev_mode: true
      integration_test_mode: true
      max_messages: 50
      truncate_staging_dataset: true
      service_bus_config:
        connection_string_block_name: asb-oc-datalake-coupon-dev
        topic_name: oc-datalake-coupon
        subscription_name: datahub-peng-dif
      snowflake_config:
        snowflake_block_name: snowflake-asb-online-couponing-connector-dev
        schema_contract:
          tables: evolve
          columns: evolve
          data_type: evolve
        write_disposition: merge
    ```

## Snowflake Tables

### Schema: `STG_PRD.asb_online_couponing`

| Table | Source Topic | Refresh Frequency |
|-------|-------------|-------------------|
| `oc_coupon_personalization` | `oc-coupon-personalization` | Hourly |
| `oc_datalake_coupon` | `oc-datalake-coupon` | Hourly |
| `oc_datalake_promotion` | `oc-datalake-promotion` | Hourly |
| `oc_datalake_transaction` | `oc-datalake-transaction` | Hourly |

All tables use the **merge** write disposition with `_message_id` as the primary merge key. Each table has a fixed schema: the Service Bus metadata columns below plus a single `payload VARIANT` column holding the complete original message body JSON, and the standard dlt housekeeping columns.

| Column | Description |
|--------|-------------|
| `_message_id` | Service Bus message ID — merge key; guarantees idempotent re-runs |
| `_enqueued_time_utc` | UTC timestamp when the message entered the Service Bus queue |
| `_sequence_number` | Message sequence number |
| `_delivery_count` | Number of delivery attempts |
| `_enqueued_sequence_number` | Sequence number at enqueue time |
| `_application_properties` | Application-defined header properties |
| `payload` | Full original message body stored as Snowflake `VARIANT`; query with `payload:<key>::<type>` |
| `_dlt_load_id` | dlt load package identifier |
| `_dlt_id` | dlt unique row identifier |

!!! info "Schema contract"
    In PROD and QA, the dlt schema contract is set to `columns: freeze` and `data_type: freeze`. This means unexpected new columns or type changes in incoming messages will raise an error rather than silently mutating the schema. In DEV / integration tests all three contract dimensions (`tables`, `columns`, `data_type`) are set to `evolve` to allow schema exploration. With payload stored as `VARIANT`, new or removed keys in the upstream message body no longer trigger schema-contract violations — only changes to the metadata columns can raise a `SchemaFrozenException`.

## Deployments

The connector has **16 :simple-prefect: Prefect deployments** — one per topic per environment tier:

| Deployment Name | Topic | Schedule | Environment | Notes |
|----------------|-------|----------|-------------|-------|
| `asb_oc_coupon_personalization_prod` | `oc-coupon-personalization` | `0 2 * * *` | PROD | |
| `asb_oc_datalake_coupon_prod` | `oc-datalake-coupon` | `0 2 * * *` | PROD | |
| `asb_oc_datalake_promotion_prod` | `oc-datalake-promotion` | `0 2 * * *` | PROD | |
| `asb_oc_datalake_transaction_prod` | `oc-datalake-transaction` | `0 2 * * *` | PROD | |
| `asb_oc_coupon_personalization_qa` | `oc-coupon-personalization` | `0 1 * * *` | QA | `STG_DEV` database |
| `asb_oc_datalake_coupon_qa` | `oc-datalake-coupon` | `0 1 * * *` | QA | `STG_DEV` database |
| `asb_oc_datalake_promotion_qa` | `oc-datalake-promotion` | `0 1 * * *` | QA | `STG_DEV` database |
| `asb_oc_datalake_transaction_qa` | `oc-datalake-transaction` | `0 1 * * *` | QA | `STG_DEV` database |
| `test_asb_oc_coupon_personalization` | `oc-coupon-personalization` | manual | DEV | `dev_mode=true`, `max_messages=50` |
| `test_asb_oc_datalake_coupon` | `oc-datalake-coupon` | manual | DEV | `dev_mode=true`, `max_messages=50` |
| `test_asb_oc_datalake_promotion` | `oc-datalake-promotion` | manual | DEV | `dev_mode=true`, `max_messages=50` |
| `test_asb_oc_datalake_transaction` | `oc-datalake-transaction` | manual | DEV | `dev_mode=true`, `max_messages=50` |

All schedules use the `Europe/Berlin` timezone.

## Error Handling & Monitoring

### Message Processing Failures

!!! warning "Invalid JSON — Dead-lettered (PROD only)"
    **Symptom**: Log line `Dead-lettering message <id>: body is not valid JSON.` (PROD) or `Skipping dead-letter for message <id> in non-PROD environment` (DEV/QA).

    **Cause**: The Incentives OC platform published a message whose body cannot be parsed as JSON.

    **Resolution**: In PROD, the message is moved to the dead-letter queue automatically. Inspect the dead-letter queue in the Azure portal to diagnose the upstream issue. In DEV/QA, the message is logged as a warning and skipped but remains on the subscription. In all environments, the pipeline continues processing remaining messages unaffected.

!!! warning "Message Lock Expiry"
    **Symptom**: `azure.servicebus.exceptions.MessageLockLostError`

    **Cause**: Because messages are now completed per batch (immediately after each batch loads), `MessageLockLostError` on `complete_messages()` calls is **not expected in normal operation**. If it still occurs, `max_lock_renewal_duration` is too short for the time required to load a single batch.

    **Resolution**: Increase `max_lock_renewal_duration` in the deployment parameters, or reduce `max_message_count` to decrease the load time per batch. Note that unlike the previous drain-then-load approach, the lock only needs to survive one batch load, not the full subscription drain.

!!! warning "Authentication Failures"
    **Symptom**: `azure.servicebus.exceptions.ServiceBusAuthenticationError` or Snowflake connection error at startup.

    **Cause**: Expired or missing :simple-prefect: **Prefect** Secret block (`asb-oc-<topic>-<env>`) or `SnowflakeConnector` block (`snowflake-asb-online-couponing-connector-<env>`).

    **Resolution**: Verify the block exists in the :simple-prefect: **Prefect** UI and that the stored credential is still valid.

!!! warning "Schema Contract Violation"
    **Symptom**: dlt raises a `SchemaFrozenException` or similar error in PROD/QA.

    **Cause**: The upstream message introduced a change to the **metadata columns** (e.g. a type change on `_message_id` or a similarly named metadata field), violating the `columns: freeze` / `data_type: freeze` contract. Payload key additions or removals no longer trigger this error since the full message body is stored as a single `payload VARIANT` column.

    **Resolution**: Review the new message schema with the Incentives OC team. Update the schema contract or explicitly evolve the :simple-snowflake: **Snowflake** table schema before re-enabling the deployment.

### Monitoring

- **:simple-prefect: Prefect UI**: Monitor flow runs per deployment. Each deployment maps to a single topic, making it easy to isolate failures.
- **Concurrency**: All deployments have `limit: 1` with `CANCEL_NEW` collision strategy — no parallel runs for the same topic.
- **Logs**: Prefect logs include the topic name, record counts drained, completion successes/failures, and the dlt `LoadInfo` summary.

## Usage Examples

### Running Manually

```bash
# Trigger production deployment for oc-datalake-coupon
prefect deployment run "copy-asb-online-couponing-to-snowflake/asb_oc_datalake_coupon_prod"

# Trigger QA deployment for oc-coupon-personalization
prefect deployment run "copy-asb-online-couponing-to-snowflake/asb_oc_coupon_personalization_qa"

# Run integration test deployment (manual trigger, limits to 50 messages)
prefect deployment run "copy-asb-online-couponing-to-snowflake/test_asb_oc_datalake_coupon"
```

### Local Development

```bash
cd prefect/connectors/asb_online_couponing

# Configure credentials in environment (see local_debug_entrypoint.py for reference)
python local_debug_entrypoint.py
```

### Full Reload (drop and re-ingest)

To re-process all messages from scratch, set `refresh_mode: "drop_resources"` in the deployment parameters and trigger a manual run. This drops the dlt pipeline state and recreates the target :simple-snowflake: **Snowflake** table.

!!! warning "Use with caution"
    Setting `refresh_mode: "drop_resources"` will truncate the Snowflake target table before re-loading. Only use this when a full reload is intentional and coordinated with downstream consumers.

## Related Documentation

- [Standard Integration Pattern](../other/sip.md)
- [dlt Style Guide](../style_guides/dlt.md)
- [Prefect Orchestration](../devops/prefect.md)
- [Connector Structure Principles](../principles/connector_structure.md)
