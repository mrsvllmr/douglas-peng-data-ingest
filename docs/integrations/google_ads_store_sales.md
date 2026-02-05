# :material-google-ads: Google Ads Store Sales

Extracts store sales transaction data from :simple-snowflake: **Snowflake** and uploads it to the :material-google-ads: **Google Ads** API for offline conversion tracking, enabling attribution of in-store purchases to :material-google-ads: **Google Ads** campaigns.

## Overview

| Property | Value |
|----------|-------|
| **Source System** | :simple-snowflake: **Snowflake** (`DATA_SUPPLY_PRD.ADSALES`) |
| **Destination** | :material-google-ads: **Google Ads** Offline User Data Job (Store Sales Upload) |
| **Connector Type** | Export |
| **Technology** | :material-google-ads: **Google Ads** API v23, :simple-prefect: **Prefect** |
| **Schedule** | `0 6 * * *` – daily at 06:00 Europe/Berlin |
| **Deployment** | One flow run per country (e.g. `google_ads_store_sales_nl_dev`) |

## Purpose & Business Context

The Douglas marketing team needs to close the attribution loop between online ad spend and in-store revenue. When a customer clicks a :material-google-ads: **Google Ads** ad but completes their purchase in a physical store, :material-google-ads: **Google Ads** has no visibility into that conversion — unless it is explicitly reported via the [Store Sales Upload](https://support.google.com/google-ads/answer/7506124) feature.

This connector bridges that gap by exporting validated, SHA-256 hashed transaction records from :simple-snowflake: **Snowflake** to :material-google-ads: **Google Ads** as offline conversions. Google can then match uploaded customer identifiers (email, phone, name + address) to signed-in users and attribute the purchase to the campaign that drove it.

By importing these offline conversions, :material-google-ads: **Google Ads**'s bidding algorithms can optimize ad delivery toward customers who actually buy in stores rather than only rewarding website interactions.

!!! info "Privacy by Design"
    All personally identifiable information (email, phone, name) is **SHA-256 hashed before it ever reaches this connector**. The hashing happens upstream in :simple-snowflake: **Snowflake**. This connector only validates that hashes are in the correct format — it never sees or processes raw PII.

## How It Works

### Data Flow

```
:simple-snowflake: **Snowflake** state table
        |
        ▼ (load previous cursor)
:simple-snowflake: **Snowflake** source table ──▶ validate & transform ──▶ :material-google-ads: **Google Ads** Offline User Data Job
                                                              │
                                          save state + cursor ◄──────────────────┘
```

1. **Load State**: The previous cursor timestamp is read from a :simple-snowflake: **Snowflake** state table to determine where incremental loading should start.
2. **Extract**: New rows are queried from the source :simple-snowflake: **Snowflake** table, filtered to the configured country and cursor field.
3. **Validate**: Each row is parsed into a `StoreSalesTransaction` Pydantic model. Validation checks SHA-256 hash format and requires at least one valid identifier (email, OR mobile phone, OR first name + last name + city + country + ZIP).
4. **Upload**: Valid transactions are written to a :material-google-ads: **Google Ads** `OfflineUserDataJob` in batches. The job is then started asynchronously.
5. **Poll**: The connector polls the :material-google-ads: **Google Ads** API until the job reaches a terminal state (`SUCCESS` or `FAILED`), with configurable timeout and interval.
6. **Save State**: The new cursor and run metrics (counts, status, job resource name) are written back to the :simple-snowflake: **Snowflake** state table. State is **skipped** when `validate_only: true`.
7. **Artifact**: A :simple-prefect: **Prefect** table artifact is created summarising upload statistics for the run.

### Architecture

- **:simple-prefect: **Prefect** Flow**: `prefect/connectors/google_ads_store_sales/main.py`
- **Configuration**: `prefect/connectors/google_ads_store_sales/config.py`
- **Transaction Model**: `prefect/connectors/google_ads_store_sales/models.py`
- **Deployment**: `prefect/connectors/google_ads_store_sales/prefect.yaml`

### Key Features

- ✅ **Incremental loading** – cursor-based, picks up from where the last run left off
- ✅ **Per-country routing** – one flow run per country; an orchestrator spawns runs per country
- ✅ **SHA-256 hashed PII only** – hashing is done upstream; this connector validates hash format only
- ✅ **Validate-only mode** – set `validate_only: true` for a safe dry run (no :material-google-ads: **Google Ads** writes, no state saved)
- ✅ **Batch uploads** – configurable batch size (default 10,000) with per-batch result logging
- ✅ **Job status polling** – polls until `SUCCESS` or `FAILED` with configurable timeout
- ✅ **Partial failure handling** – individual operation failures are counted without failing the entire job
- ✅ **State audit trail** – every run recorded in :simple-snowflake: **Snowflake** for cursor management and auditing

## Configuration

### `SnowflakeSourceConfig`

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `snowflake_block_name` | `str` | *(required)* | :simple-prefect: **Prefect** `SnowflakeConnector` block name |
| `database` | `str` | `DATA_SUPPLY_PRD` | :simple-snowflake: **Snowflake** source database |
| `schema_name` | `str` | `ADSALES` | :simple-snowflake: **Snowflake** source schema |
| `table_name` | `str` | `DM_DATA_SUPPLY__ADSALES_GOOGLE_DATA` | Source table |
| `cursor_field` | `str` | `CONVERSION_TIME` | Column used for incremental cursor |
| `start_date` | `datetime \| None` | `None` | Hard floor for the very first run (ISO format) |
| `max_rows` | `int \| None` | `None` | Row limit — useful for testing; `None` means unlimited |

### `StateTrackingConfig`

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `database` | `str` | `DATA_SUPPLY_PRD` | :simple-snowflake: **Snowflake** database for the state table |
| `schema_name` | `str` | `ADSALES` | :simple-snowflake: **Snowflake** schema for the state table |
| `table_name` | `str` | `GOOGLE_ADS_STORE_SALES_STATE` | State table name |
| `connector_name` | `str \| None` | *(auto-set)* | Set automatically to `google_ads_store_sales_{COUNTRY}` |

### `CountryConfig`

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `country_code` | `str` | *(required)* | ISO 3166-1 alpha-2 country code (e.g. `DE`, `NL`) |
| `client_id` | `str` | *(required)* | Google Ads customer ID |
| `account_name` | `str` | *(required)* | Human-readable account name (for logging) |
| `conversion_action_id` | `str` | *(required)* | Google Ads conversion action ID for store sales |

### `GoogleAdsConfig`

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `credentials_block_name` | `str` | `google-ads-credentials` | :simple-prefect: **Prefect** `GoogleAdsCredentials` block name |
| `batch_size` | `int` | `10000` | Operations per `AddOfflineUserDataJobOperations` request |
| `loyalty_fraction` | `float` | `1.0` | Fraction of sales associated with a customer identifier |
| `transaction_upload_fraction` | `float` | `1.0` | Fraction of identifiable sales being uploaded |
| `enable_partial_failure` | `bool` | `True` | Return partial results rather than failing the whole request |
| `enable_warnings` | `bool` | `True` | Include API warnings in responses |
| `validate_only` | `bool` | `False` | Dry-run mode — validates but does not persist |
| `job_status_check_timeout` | `int` | `1440` | Max polling duration in **minutes** |
| `job_status_check_interval` | `int` | `1` | Polling interval in **minutes** |

### Top-level `GoogleAdsStoreSalesConfig`

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `env` | `"DEV" \| "QA" \| "PROD"` | *(required)* | Environment identifier |
| `log_level` | `"DEBUG" \| "INFO" \| "WARNING"` | `INFO` | Overridden to `DEBUG` in DEV |
| `max_rows_per_job` | `int` | `1_000_000` | Max rows per single `OfflineUserDataJob` |

### Environment-Specific Examples

=== "DEV (NL)"
    ```yaml
    # google_ads_store_sales_nl_dev deployment
    env: DEV
    source_config:
      snowflake_block_name: snowflake-google-ads-store-sales-connector-dev
      database: DATA_SUPPLY_QA
      schema_name: ADSALES
      table_name: DM_DATA_SUPPLY__ADSALES_GOOGLE_DATA
      cursor_field: CONVERSION_TIME
      start_date: "2026-02-01T00:00:00Z"
      max_rows: 3
    state_config:
      database: DATA_SUPPLY_QA
    google_ads_config:
      credentials_block_name: google-ads-credentials
      batch_size: 10000
      loyalty_fraction: 1.0
      transaction_upload_fraction: 1.0
      enable_partial_failure: true
      validate_only: true          # No writes to :material-google-ads: **Google Ads** in DEV
    country_config:
      country_code: NL
      client_id: "3717720780"
      account_name: Douglas NL MCC
      conversion_action_id: "1068572600"
    ```

=== "Production (template)"
    ```yaml
    env: PROD
    source_config:
      snowflake_block_name: snowflake-google-ads-store-sales-connector-prod
      database: DATA_SUPPLY_PRD
      schema_name: ADSALES
      table_name: DM_DATA_SUPPLY__ADSALES_GOOGLE_DATA
      cursor_field: CONVERSION_TIME
      start_date: "2026-02-01T00:00:00Z"
    state_config:
      database: DATA_SUPPLY_PRD
    google_ads_config:
      credentials_block_name: google-ads-credentials
      batch_size: 10000
      loyalty_fraction: 1.0
      transaction_upload_fraction: 1.0
      enable_partial_failure: true
      validate_only: false
    country_config:
      country_code: DE   # one deployment per country
      client_id: "<google-ads-customer-id>"
      account_name: Douglas DE MCC
      conversion_action_id: "<conversion-action-id>"
    ```

## Snowflake Setup

### Source Table

The connector reads from a configurable :simple-snowflake: **Snowflake** table. The default is:

```
DATA_SUPPLY_PRD.ADSALES.DM_DATA_SUPPLY__ADSALES_GOOGLE_DATA
```

Expected columns:

| Column | Type | Description |
|--------|------|-------------|
| `EMAIL` | `VARCHAR` | SHA-256 hashed email |
| `FIRST_NAME` | `VARCHAR` | SHA-256 hashed first name |
| `LAST_NAME` | `VARCHAR` | SHA-256 hashed last name |
| `MOBILE_PHONE_NUMBER` | `VARCHAR` | SHA-256 hashed mobile phone |
| `RESIDENTIAL_PHONE_NUMBER` | `VARCHAR` | SHA-256 hashed residential phone |
| `CITY` | `VARCHAR` | City (plaintext) |
| `COUNTRY` | `VARCHAR` | Country code (plaintext, used for row filtering) |
| `ZIP` | `VARCHAR` | Postal code (plaintext) |
| `CONVERSION_NAME` | `VARCHAR` | Name of the conversion action |
| `CONVERSION_TIME` | `TIMESTAMP_NTZ` | Timestamp of the in-store transaction (cursor field) |
| `CONVERSION_VALUE` | `FLOAT` | Transaction value |
| `CONVERSION_CURRENCY` | `VARCHAR` | ISO 4217 currency code (e.g. `EUR`) |
| `AD_PERSONALIZATION` | `VARCHAR` | Consent flag: `Granted`, `Denied`, or `NULL` |
| `AD_USER_DATA` | `VARCHAR` | Consent flag: `Granted`, `Denied`, or `NULL` |

!!! warning "PII Hashing Requirement"
    All PII columns (`EMAIL`, `FIRST_NAME`, `LAST_NAME`, `MOBILE_PHONE_NUMBER`, `RESIDENTIAL_PHONE_NUMBER`) **must already be SHA-256 hashed** before landing in this table. The connector validates the hash format (64 hex characters) but will fail rows that contain unhashed values.

### State Table

The state table is created automatically on first run. Default location:

```
DATA_SUPPLY_PRD.ADSALES.GOOGLE_ADS_STORE_SALES_STATE
```

One row is written per flow run per country. It records the cursor value, run status, upload counts, and the :material-google-ads: **Google Ads** job resource name. This table serves as both the **checkpoint** for incremental loading and an **audit log** of every run.

## Prefect Blocks

Two :simple-prefect: **Prefect** blocks must be created before running this connector:

### `SnowflakeConnector`

Provides credentials and connection parameters for :simple-snowflake: **Snowflake** access (both source and state tables).

- **Block type**: `SnowflakeConnector` (from `prefect-snowflake`)
- **Block name**: configured via `source_config.snowflake_block_name`
- **Example name**: `snowflake-google-ads-store-sales-connector-dev`

### `GoogleAdsCredentials`

Provides OAuth 2.0 credentials for the :material-google-ads: **Google Ads** API.

- **Block type**: `GoogleAdsCredentials` (from `prefect-google-ads` or equivalent)
- **Block name**: configured via `google_ads_config.credentials_block_name`
- **Default name**: `google-ads-credentials`
- **Required fields**: developer token, client ID, client secret, refresh token, login customer ID

!!! note "Login Customer ID"
    The `login_customer_id` in the credentials block should be the MCC (manager account) ID. The per-country `client_id` in `CountryConfig` is the leaf account to upload into.

## Deployment

Deployments are defined per country. The current `prefect.yaml` contains a DEV deployment for the Netherlands. Production deployments follow the same pattern with `validate_only: false` and the production Snowflake block.

### Running Manually

```bash
# Trigger the DEV NL deployment
prefect deployment run "Google Ads Store Sales Upload/google_ads_store_sales_nl_dev"
```

### Local Development

```bash
# From the repository root
uv sync --group google_ads_store_sales

# Run the flow serve entrypoint (uses validate_only: true and max_rows: 3)
uv run python prefect/connectors/google_ads_store_sales/main.py
```

### Deploying

```bash
# Build, push, and register all deployments in :simple-prefect: **Prefect** yaml
uv run prefect deploy --all --prefect-file prefect/connectors/google_ads_store_sales/prefect.yaml
```

## Troubleshooting

### Transactions Rejected at Validation

!!! warning "Invalid identifier"
    **Symptom**: Log line `No valid identifier (email, phone, or name+address)` and rows appear in the `invalid_count` metric.

    **Cause**: The row has no usable customer identifier. :material-google-ads: **Google Ads** requires at least one of: a hashed email, a hashed phone number, or all three of (hashed first name + hashed last name + city + country + ZIP).

    **Resolution**: Investigate upstream data quality in the source :simple-snowflake: **Snowflake** table. The row is skipped — overall upload continues.

!!! warning "SHA-256 hash format error"
    **Symptom**: Validation error for field `hashed_email` (or similar) with message about hash format.

    **Cause**: The column contains a value that is not a 64-character lowercase hex string (i.e. PII was not hashed upstream, or a placeholder value was written).

    **Resolution**: Fix the upstream hashing pipeline. Affected rows are skipped.

### Authentication Failures

!!! warning ":material-google-ads: **Google Ads** API AuthenticationError"
    **Symptom**: Flow fails immediately during `create_google_ads_client` with an authentication error.

    **Cause**: The `google-ads-credentials` :simple-prefect: **Prefect** block has invalid or expired credentials.

    **Resolution**: Refresh the OAuth refresh token and update the :simple-prefect: **Prefect** block. Verify the developer token and `login_customer_id` are correct.

### Job Polling Timeout

!!! warning "Job status check timeout"
    **Symptom**: Flow fails after `job_status_check_timeout` minutes with a timeout error.

    **Cause**: The :material-google-ads: **Google Ads** `OfflineUserDataJob` is still running after the configured timeout. Large uploads can take several hours.

    **Resolution**: Increase `job_status_check_timeout` (default 1440 minutes = 24 hours) or investigate the job status in the :material-google-ads: **Google Ads** UI using the `job_resource_name` recorded in the state table.

### No New Transactions

!!! warning "No new transactions to process"
    **Symptom**: Log line `No new transactions to process` and the flow exits early.

    **Cause**: Either no new rows exist beyond the current cursor, or the `cursor_field` or `start_date` configuration is incorrect.

    **Resolution**: Verify that new data has arrived in the source table and that `cursor_field` maps to the correct timestamp column.

## Related Documentation

- [Standard Integration Pattern](../other/sip.md)
- [:simple-prefect: **Prefect** Orchestration](../devops/prefect.md)
- [:material-google-ads: **Google Ads** Store Sales Upload (official docs)](https://support.google.com/google-ads/answer/7506124)
