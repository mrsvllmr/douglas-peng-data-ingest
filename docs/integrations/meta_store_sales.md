# :simple-meta: Meta Store Sales Connector

## 📋 Overview

The **Meta Store Sales** connector extracts offline store order data from :simple-snowflake: **Snowflake** and submits it to :simple-meta: **Meta**'s **Conversions API (CAPI)** as `Purchase` events. This allows Douglas to attribute in-store purchases to digital ad campaigns, improving :simple-meta: **Meta**'s understanding of ad impact on real-world sales.

!!! info "Why offline conversions matter"
    Without offline conversion data, :simple-meta: **Meta**'s ad models only see online signals (clicks, website visits). Physical store sales — which represent a significant share of Douglas revenue — are invisible to the algorithm, causing it to under-value campaigns that drive in-store purchases. Feeding CAPI data closes this attribution gap and improves budget allocation and audience targeting.

* **Flow entrypoint:** `prefect/connectors/meta_store_sales/main.py:send_store_sales_to_meta`
* **Connector location:** `prefect/connectors/meta_store_sales/`
* **Active countries:** DE (Germany), AT (Austria), PL (Poland)

---

## 🏗️ Architecture / Data Flow

The connector runs as a single :simple-prefect: **Prefect** flow with three main tasks:

```mermaid
flowchart TD
    B[Load cursor from state table\n:simple-snowflake: **Snowflake** CONNECTOR_STATE]
    B --> C{Cursor exists?}
    C -- No --> D[Use start_date as lower bound]
    C -- Yes --> E[Use cursor_timestamp as lower bound]
    D --> F[fetch_orders_from_snowflake\nSELECT ... WHERE CONVERSION_TIME > cursor\nAND COUNTRY = country]
    E --> F
    F --> G{Any rows\nreturned?}
    G -- No --> H([End: nothing to process])
    G -- Yes --> I[transform_to_events\nMap rows → MetaEvent objects\nHash PII, validate user data]
    I --> J[send_events_batch\nPOST batches to :simple-meta: **Meta** CAPI\nup to 1000 events per request]
    J --> K[Save new cursor\nCONVERSION_TIME of last row]
    K --> L[create_run_artifact\nPrefect table artifact with metrics]
    L --> M([End: SUCCESS])
    F -- exception --> N[create_run_artifact\nstatus=FAILED]
    N --> O([Re-raise exception])
```

### Step-by-step description

1. **Load cursor** — `StateManager.load_cursor()` queries the :simple-snowflake: **Snowflake** state table for the most recent `cursor_timestamp` for the configured country. On first run, returns `None` and the flow falls back to `start_date`.
2. **Fetch orders** — `fetch_orders_from_snowflake` builds and executes a parameterised SQL query against the source table. The country code is always passed as a bound parameter (not interpolated) to prevent SQL injection. An optional `fetch_batch_size` limit can be applied.
3. **Transform events** — `transform_to_events` maps each :simple-snowflake: **Snowflake** row to a `MetaEvent` Pydantic object. Rows that fail validation (e.g. no strong customer identifier) are counted as `invalid_events` and skipped; the flow continues with valid events only.
4. **Send to :simple-meta: **Meta** CAPI** — `send_events_batch` splits events into batches of up to `api_batch_size` (default 1000) and POSTs each batch to the :simple-meta: **Meta** Graph API. Transient failures are retried internally with exponential backoff (see [Error Handling](#error-handling--retry-logic)).
5. **Save cursor** — After all batches are sent, the `CONVERSION_TIME` of the last processed row is persisted as the new cursor.
6. **Artifact** — A :simple-prefect: **Prefect** table artifact is created summarising events processed, events sent, invalid events, API calls, and success rate.

---

## ⚙️ Configuration

All configuration is provided via :simple-prefect: **Prefect** deployment parameters as a `MetaStoreConfig` object. There are four nested config models.

### `MetaStoreConfig` (top-level)

| Parameter | Type | Required | Default | Description |
|---|---|---|---|---|
| `country` | `str` | Yes | — | ISO country code for this deployment (e.g. `DE`, `AT`, `PL`). Used to filter source rows and key the state table. |
| `meta_api` | `MetaApiConfig` | Yes | — | :simple-meta: **Meta** Conversions API settings (see below). |
| `snowflake_source` | `SnowflakeSourceConfig` | Yes | — | Source table settings (see below). |
| `snowflake_state` | `SnowflakeStateConfig` | Yes | — | State table settings (see below). |
| `start_date` | `datetime \| None` | Conditional | `null` | Lower bound for initial run. Required when no cursor exists in the state table. |
| `last_cursor` | `datetime \| None` | Conditional | `null` | Overrides the cursor loaded from :simple-snowflake: **Snowflake**. Useful for backfilling. Either `start_date` or `last_cursor` must be set. |
| `dev_mode` | `bool` | No | `false` | Enables development mode. When `true`, flows use a test event code and reduced batch sizes. |

!!! warning "`start_date` vs `last_cursor`"
    On very first run for a new country, the state table is empty. You **must** provide `start_date` so the flow knows where to begin. On subsequent runs, the saved cursor takes precedence. Setting `last_cursor` bypasses the saved state entirely — use it only for intentional backfills or re-runs.

### `MetaApiConfig`

| Parameter | Type | Required | Default | Description |
|---|---|---|---|---|
| `credentials_block_name` | `str` | Yes | — | Name of the `MetaCredentialsBlock` :simple-prefect: **Prefect** block (e.g. `meta-credentials-de`). |
| `api_batch_size` | `int` | No | `1000` | Events per API request. Must be 1–1000 (:simple-meta: **Meta** API hard limit). |
| `api_version` | `str` | No | `v21.0` | :simple-meta: **Meta** Graph API version string. |
| `test_event_code` | `str | None` | No | `None` | Test event code from :simple-meta: **Meta** Events Manager. Set only for dev/QA runs; leave `None` in production. |
| `max_retries` | `int` | No | `3` | Maximum retry attempts for transient errors (rate limits, 5xx). Range 0–10. |

### `SnowflakeSourceConfig`

| Parameter | Type | Required | Default | Description |
|---|---|---|---|---|
| `connector_block_name` | `str` | Yes | — | Name of the `SnowflakeConnector` :simple-prefect: **Prefect** block. |
| `database` | `str` | Yes | — | :simple-snowflake: **Snowflake** database containing the source table (e.g. `STG_PRD`). |
| `table_schema` | `str` | Yes | — | :simple-snowflake: **Snowflake** schema (e.g. `META_STORE_SALES`). |
| `table` | `str` | Yes | — | Source table name (e.g. `STORE_ORDERS_DE`). |
| `fetch_batch_size` | `int | None` | No | `None` | Maximum rows returned per query. `None` = no limit. Must be positive if set. |
| `query_template` | `str` | No | Built-in | SQL query template. Rarely needs overriding; change only if source schema changes. |

### `SnowflakeStateConfig`

| Parameter | Type | Required | Default | Description |
|---|---|---|---|---|
| `connector_block_name` | `str` | Yes | — | Name of the `SnowflakeConnector` :simple-prefect: **Prefect** block for state storage. |
| `database` | `str` | No | `STG_DEV` | Database for the state table. Use `STG_PRD` in production. |
| `table_schema` | `str` | No | `META_STORE_SALES` | Schema for the state table. |
| `table` | `str` | No | `CONNECTOR_STATE` | Table for cursor persistence. |

---

## 🧩 :simple-prefect: **Prefect** Blocks

The connector requires two types of :simple-prefect: **Prefect** blocks: one for :simple-meta: **Meta** API credentials and one (or two) for :simple-snowflake: **Snowflake** connectivity.

### `MetaCredentialsBlock`

`MetaCredentialsBlock` is a custom :simple-prefect: **Prefect** block defined in `models.py`. It holds the three credentials required to authenticate with the :simple-meta: **Meta** Conversions API.

| Field | Type | Description |
|---|---|---|
| `dataset_id` | `str` | The offline dataset ID. Events are posted to this dataset's endpoint. |
| `access_token` | `SecretStr` | :simple-meta: **Meta** System User access token. Stored as a :simple-prefect: **Prefect** secret. |

**Naming convention:** `meta-credentials-{country_lower}` — for example `meta-credentials-de`, `meta-credentials-at`.

**To register a new country's block**, set the following environment variables and run `blocks.py`:

```bash
export META_DATASET_ID_XX=<dataset_id>
export META_ACCESS_TOKEN_XX=<access_token>
python prefect/connectors/meta_store_sales/blocks.py
```

Replace `XX` with the ISO country code. The block will be saved as `meta-credentials-xx`.

!!! tip "Credentials source"
    :simple-meta: **Meta** access tokens are long-lived System User tokens generated in :simple-meta: **Meta** Business Manager. Tokens should be created under a System User with the `Manage` permission on the relevant dataset. Rotate tokens if they are ever exposed.

Currently registered countries (from `blocks.py`): **DE, AT, CH, NL, BE**. Active production deployments also exist for **PL** (add `meta_credentials_pl` when onboarding Poland).

### :simple-snowflake: **Snowflake** Connector Blocks

Two `SnowflakeConnector` :simple-prefect: **Prefect** blocks are used:

| Block name | Environment | Database | Warehouse |
|---|---|---|---|
| `snowflake-meta-store-sales-connector-prd` | Production | `DATA_SUPPLY_PRD` | `LOADER_PRD` |
| `snowflake-meta-store-sales-connector-dev` | Dev / QA | `DATA_SUPPLY_QA` | `LOADER_DEV` |

Both use the `S_STORE_SALES_META_API` :simple-snowflake: **Snowflake** role and PKI authentication via `PREFECT_SNOWFLAKE_PRIVATE_KEY`. To register these blocks run `blocks.py` against the appropriate :simple-prefect: **Prefect** API URL.

---

## 📊 :simple-snowflake: **Snowflake** Tables

### Source Table

One source table per country, all in schema `META_STORE_SALES` (production database `STG_PRD`):

- `STORE_ORDERS_DE` — Germany
- `STORE_ORDERS_AT` — Austria
- `STORE_ORDERS_PL` — Poland

| Column | Type | Description |
|---|---|---|
| `ORDER_ID` | `VARCHAR` | Unique order identifier. Used as `event_id` for :simple-meta: **Meta** deduplication. |
| `CONVERSION_TIME` | `TIMESTAMP_NTZ` | When the purchase occurred in-store. Used as the cursor field and as `event_time`. |
| `EMAIL` | `VARCHAR` | Customer email address, pre-hashed with SHA256 in :simple-snowflake: **Snowflake**. |
| `MOBILE_PHONE_NUMBER` | `VARCHAR` | Customer phone number, pre-hashed with SHA256 in :simple-snowflake: **Snowflake**. |
| `FIRST_NAME` | `VARCHAR` | Customer first name, pre-hashed with SHA256 in :simple-snowflake: **Snowflake**. |
| `LAST_NAME` | `VARCHAR` | Customer last name, pre-hashed with SHA256 in :simple-snowflake: **Snowflake**. |
| `COUNTRY` | `VARCHAR` | ISO country code (e.g. `DE`). Used as a filter parameter. |
| `CONVERSION_VALUE` | `NUMERIC` | Total purchase value. |
| `CONVERSION_CURRENCY` | `VARCHAR` | ISO 4217 currency code (e.g. `EUR`). Normalised to uppercase. |
| `STORE_DATA` | `VARIANT / VARCHAR` | JSON object with store metadata. Expected key: `store_code`. |
| `PURCHASE_CONTENTS` | `VARIANT / VARCHAR` | JSON array of product items. Each item: `id`, `quantity`, `price`, `brand`. |

!!! info "PII hashing"
    Fields `EMAIL`, `MOBILE_PHONE_NUMBER`, `FIRST_NAME`, and `LAST_NAME` arrive **pre-hashed** from :simple-snowflake: **Snowflake** using SHA256 (lowercase, normalised). The `country` field on `UserData` is hashed in-flight by a Pydantic field validator. No raw PII is ever held in the connector process or transmitted to :simple-meta: **Meta**.

!!! warning "Event validation"
    Each row must contain at least one **strong identifier** — email (`em`), phone (`ph`), or external ID — to meet :simple-meta: **Meta**'s baseline matching requirements. Rows without a strong identifier are discarded, counted as `invalid_events`, and logged as warnings. The flow does not fail on invalid rows.

### State Table

Table: `{database}.META_STORE_SALES.CONNECTOR_STATE` (one table shared across all countries).

| Column | Type | Description |
|---|---|---|
| `country` | `VARCHAR(10) NOT NULL` | Country code this cursor belongs to. |
| `cursor_timestamp` | `TIMESTAMP_NTZ NOT NULL` | The `CONVERSION_TIME` of the last successfully processed order. |
| `inserted_at` | `TIMESTAMP_NTZ NOT NULL` | When this state record was written. |

**Design:** The table is **append-only** — each run inserts a new row rather than updating an existing one. The current cursor for a country is the row with the highest `inserted_at`. This retains a full history of cursor progression for auditing and debugging.

The `StateManager` creates the state table automatically on first run (`CREATE TABLE IF NOT EXISTS`), so no manual DDL is required.

---

## 🚀 Deployments

All deployments are defined in `prefect/connectors/meta_store_sales/prefect.yaml`. Production deployments run daily; QA deployments share the same schedule but are **inactive by default**.

| Deployment Name | Country | Environment | Schedule | Active |
|---|---|---|---|---|
| `meta_store_sales_de_prod` | Germany (DE) | Production | Daily 06:00 Europe/Berlin | Yes |
| `meta_store_sales_at_prod` | Austria (AT) | Production | Daily 06:00 Europe/Berlin | Yes |
| `meta_store_sales_pl_prod` | Poland (PL) | Production | Daily 06:00 Europe/Berlin | Yes |
| `meta_store_sales_de_qa` | Germany (DE) | QA | Daily 08:00 Europe/Berlin | No |
| `meta_store_sales_at_qa` | Austria (AT) | QA | Daily 08:00 Europe/Berlin | No |
| `meta_store_sales_pl_qa` | Poland (PL) | QA | Daily 08:00 Europe/Berlin | No |
| `test_meta_store_sales_de` | Germany (DE) | Integration Test | 08:00 Europe/Berlin | No |

!!! info "Concurrency"
    All deployments are configured with `limit: 1, collision_strategy: CANCEL_NEW`. If a run is already in progress when the schedule fires, the new run is cancelled. This prevents duplicate event submission from overlapping runs.

!!! info "Per-country deployment design"
    Each country has its own deployment rather than looping over countries in a single flow run. This isolates failures — a problem with one country's credentials or data does not affect other countries. It also allows independent schedule adjustments and makes retry behaviour simpler to reason about.

### QA deployments

QA deployments use the `STG_DEV` :simple-snowflake: **Snowflake** database and set `test_event_code: TEST12345`. With a test event code, events appear in **:simple-meta: **Meta** Events Manager → Test Events** rather than being applied to live audiences. This allows end-to-end validation without affecting ad delivery.

To run a QA deployment manually:

```bash
uv run prefect deployment run meta-store-sales/meta_store_sales_de_qa
```

### Adding a new country

1. Obtain the country's :simple-meta: **Meta** dataset ID and system user access token.
2. Add a `MetaCredentialsBlock` registration for the new country code in `blocks.py`.
3. Add parameter anchors (`xx_prod_parameters`, `xx_qa_parameters`) and deployment entries to `prefect.yaml`.
4. Register blocks and deploy:

```bash
python prefect/connectors/meta_store_sales/blocks.py
uv run prefect deploy --all --prefect-file prefect/connectors/meta_store_sales/prefect.yaml
```

---

## ⚠️ Error Handling & Retry Logic

### Task-level retries

| Task | Retries | Delay |
|---|---|---|
| `fetch_orders_from_snowflake` | 2 | 30 seconds |
| `transform_to_events` | 0 | — |
| `send_events_batch` | **0** | — |

!!! warning "No task-level retries for send_events_batch"
    Task-level retries are intentionally disabled for `send_events_batch`. If a :simple-prefect: **Prefect** task retry fired after a partial send, the already-submitted events would be re-sent, causing duplicates in :simple-meta: **Meta**. Retry logic is instead handled **inside** `MetaConversionsAPIClient._send_with_retry()`, operating at the single HTTP request level before any events are confirmed received.

### HTTP retry logic (MetaConversionsAPIClient)

The client retries individual HTTP requests on:

- **429 Too Many Requests** — :simple-meta: **Meta** rate limit hit
- **500, 502, 503, 504** — Transient server errors
- **Network errors** — Timeouts, connection resets

Retry strategy: **exponential backoff** — waits $2^{attempt}$ seconds before each retry (1 s, 2 s, 4 s, …). The maximum number of attempts is `1 + max_retries` (default: 4 total attempts).

Client errors (4xx except 429) are **not retried** — they indicate a problem with the request payload or credentials that will not resolve on retry.

### Invalid events

Rows that fail Pydantic validation during `transform_to_events` are:

- Logged as `WARNING` with the `ORDER_ID` and error message
- Counted in `invalid_events` metric
- Skipped silently; the flow continues with remaining valid events

A row is invalid if it has no strong customer identifier (no email, phone, or external ID) or if required fields like `CONVERSION_VALUE` or `CONVERSION_CURRENCY` are null.

### Flow-level failure handling

If an unhandled exception propagates out of the flow, the `except` block:

1. Logs the exception with full traceback
2. Creates a :simple-prefect: **Prefect** artifact with `status=FAILED` and whatever metrics were collected up to that point
3. Re-raises the exception so :simple-prefect: **Prefect** marks the flow run as `FAILED`

The cursor is only saved after events have been successfully sent. A failed run leaves the cursor unchanged, so the next scheduled run will re-process orders from the same position.

---

## 🧪 Development & Testing

### Running tests

```bash
# Unit tests only (fast, no external dependencies)
uv run pytest prefect/connectors/meta_store_sales/tests/unit/ -v

# All tests
uv run pytest prefect/connectors/meta_store_sales/tests/ -v
```

### Linting

```bash
uv run ruff check prefect/connectors/meta_store_sales/
uv run ruff format prefect/connectors/meta_store_sales/
```

### Local flow run

For local debugging, run `main.py` directly. Ensure Prefect API and Snowflake blocks are configured and the virtual environment is active:

```bash
cd prefect/connectors/meta_store_sales/
python main.py
```

The `__main__` block at the bottom of `main.py` contains an example configuration for a DE test run against `DATA_SUPPLY_QA`.

### Using test_event_code

Set `test_event_code` in `MetaApiConfig` to any string from :simple-meta: **Meta** Events Manager → Test Events. Events sent with this code appear in the test panel and do not affect live audiences. Always use a test event code in dev/QA environments; never set it in production.

### Checking the state table

To inspect or reset the cursor for a country:

```sql
-- View cursor history for DE
SELECT * FROM STG_DEV.META_STORE_SALES.CONNECTOR_STATE
WHERE country = 'DE'
ORDER BY inserted_at DESC;

-- Reset cursor by inserting an earlier timestamp
INSERT INTO STG_DEV.META_STORE_SALES.CONNECTOR_STATE
(country, cursor_timestamp, inserted_at)
VALUES ('DE', '2026-01-01 00:00:00', CURRENT_TIMESTAMP());
```
