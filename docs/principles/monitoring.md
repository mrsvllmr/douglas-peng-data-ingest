# 📊 Monitoring and Observability

Monitoring is a key aspect of maintaining a healthy [data ingestion framework](general_guidelines.md). This document outlines our current monitoring capabilities and future plans for comprehensive observability.

## 👁️ Current Monitoring

Currently, we leverage multiple layers of monitoring provided by [:simple-prefect: Prefect](https://docs.prefect.io/latest/develop/logging/) and [`dlt`](https://dlthub.com/docs/running-in-production/running):

### :simple-prefect: Prefect UI Monitoring

The [:simple-prefect: Prefect UI](https://docs.prefect.io/latest/ui/overview/) provides real-time visibility into [pipeline execution](orchestration.md):

- **Flow Run Status**: Track success, failure, retries, and cancellations
- **Task-Level Metrics**: Monitor individual task execution times and outcomes
- **Logs**: Access detailed [:simple-prefect: logs](https://docs.prefect.io/latest/develop/logging/) from pipeline runs with filtering capabilities
- **Run History**: View historical execution patterns and trends
- **Alerts**: Configure [notifications](https://docs.prefect.io/latest/automate/events/automations-triggers/#sending-notifications-with-automations) for flow failures

**Accessing :simple-prefect: Prefect UI**:

- **Production**: [Dashboard](http://20.8.105.126:4200/dashboard)
- **Local Development**: `http://127.0.0.1:4200`

### `dlt` Built-in Monitoring

[`dlt`](https://dlthub.com/docs/running-in-production/running#inspect-and-save-the-load-info-and-trace) provides automatic tracking of pipeline execution:

- **Load Info**: Metrics on rows processed, files created, and data volumes
- **Schema Evolution**: Track [schema changes](https://dlthub.com/docs/general-usage/schema-evolution) over time
- **State Management**: Monitor [incremental loading state](https://dlthub.com/docs/general-usage/state)
- **Load Packages**: View detailed information about each [load operation](https://dlthub.com/docs/running-in-production/running#inspect-and-save-the-load-info-and-trace)

**Accessing `dlt` Metrics**:

???+ example "Logging dlt Load Metrics"

    ```python
    from prefect import get_run_logger

    @flow(name="my-connector-flow")
    def my_connector_flow(config: Config) -> LoadInfo:
        logger = get_run_logger()

        # Run pipeline
        load_info = pipeline.run(data=source)

        # Log key metrics
        logger.info(f"✅ Load completed:")
        logger.info(f"  - Rows processed: {load_info.rows if hasattr(load_info, 'rows') else 'N/A'}")
        logger.info(f"  - Duration: {load_info.duration}s")
        logger.info(f"  - Tables loaded: {list(load_info.loads.keys())}")

        # Log per-table metrics
        for table_name, table_metrics in load_info.loads.items():
            logger.info(f"  - {table_name}: {table_metrics.rows_count} rows")

        return load_info
    ```

### Pipeline State Tables

[`dlt` creates special tables](https://dlthub.com/docs/general-usage/destination-tables#load-packages-and-load-ids) in the [:simple-snowflake: destination](loading.md) that store metadata:

- `_dlt_loads`: History of all load operations with timestamps and status
- `_dlt_version`: Schema version history
- `_dlt_pipeline_state`: Incremental loading state and cursors

**Example query to monitor loads**:

???+ example "Querying dlt Load History"

    ```sql
    -- View recent load history
    SELECT
        load_id,
        schema_name,
        status,
        inserted_at,
        row_counts
    FROM _dlt_loads
    ORDER BY inserted_at DESC
    LIMIT 100;

    -- Check for failed loads
    SELECT *
    FROM _dlt_loads
    WHERE status != 0
    ORDER BY inserted_at DESC;
    ```

## 📈 Monitoring Best Practices

### 1. Implement Comprehensive Logging

Use structured [:simple-prefect: logging](https://docs.prefect.io/latest/develop/logging/) with appropriate log levels:

```python
from prefect import get_run_logger

logger = get_run_logger()

# Info: Key milestones
logger.info(f"Processing {file_count} files from {bucket_name}")

# Debug: Detailed diagnostic information
logger.debug(f"File metadata: {file_obj}")

# Warning: Potential issues that don't stop execution
logger.warning(f"Skipping malformed record at row {row_num}")

# Error: Failures that require attention
logger.error(f"Failed to process file {filename}: {error}")
```

### 2. Track Key Performance Indicators (KPIs)

Monitor these critical metrics for each [connector](connector_structure.md):

- **Execution Time**: How long does the pipeline take?
- **Data Volume**: How many rows/files are processed?
- **Success Rate**: What percentage of runs succeed?
- **Incremental State**: Is the cursor advancing correctly?
- **Error Rate**: How many errors occur per run?

### 3. Set Up Alerting

Configure [:simple-prefect: Prefect alerts](https://docs.prefect.io/latest/automate/events/automations-triggers/) for critical events:

???+ example "Prefect Alert Configuration"

    ```yaml
    # In prefect.yaml or via Prefect UI
    automations:
      - name: Failed Pipeline Alert
        trigger:
          type: flow-run-state-change
          state_name: Failed
        actions:
          - type: send-notification
            block: slack-notifications
            subject: "Pipeline Failed: {{ flow_run.flow_name }}"
            body: |
              Flow: {{ flow_run.flow_name }}
              Status: {{ flow_run.state_name }}
              Time: {{ flow_run.start_time }}
              URL: {{ flow_run.url }}
    ```

### 4. Monitor Schema Evolution

Track [schema changes](https://dlthub.com/docs/general-usage/schema-evolution) to catch unexpected data structure modifications:

???+ example "Tracking Schema Evolution"

    ```python
    @flow(name="my-connector-flow")
    def my_connector_flow(config: Config):
        # Before load
        schema_before = pipeline.default_schema

        # Run pipeline
        load_info = pipeline.run(data=source)

        # After load
        schema_after = pipeline.default_schema

        # Check for schema changes
        if schema_before.version != schema_after.version:
            logger.warning(
                f"⚠️ Schema evolved from v{schema_before.version} to v{schema_after.version}"
            )

            # Log what changed
            new_tables = set(schema_after.tables.keys()) - set(schema_before.tables.keys())
            if new_tables:
                logger.warning(f"  - New tables: {new_tables}")
    ```

### 5. Implement Health Checks

Add health check endpoints or flows to verify [connector](connector_structure.md) readiness:

???+ example "Connector Health Check"

    ```python
    @flow(name="connector-health-check")
    def health_check(config: Config) -> bool:
        """Verify connector can access source and destination."""
        logger = get_run_logger()

        try:
            # Test source connectivity
            credentials = config.get_source_credentials()
            logger.info("✅ Source credentials valid")

            # Test destination connectivity
            config.destination_config.set_destination_credentials()
            logger.info("✅ Destination credentials valid")

            # Test incremental state
            pipeline = dlt.pipeline(pipeline_name="my_connector")
            state = pipeline.state
            logger.info(f"✅ Pipeline state accessible: {bool(state)}")

            return True

        except Exception as e:
            logger.error(f"❌ Health check failed: {e}")
            return False
    ```

## 🎯 Future Plans

We are working on a more comprehensive monitoring solution to provide deeper insights into data quality and [pipeline](extraction.md) health.

### Grafana Dashboards

Goal: Create unified dashboards that visualize the "5 Vs" of data quality for each [connector](connector_structure.md):

#### 1. Volume 📦

**What we'll measure**:

- Total rows ingested per day/hour
- Data volume in GB/TB
- File counts processed
- Growth rate over time

**Example metrics**:

```python
# Capture volume metrics
volume_metrics = {
    "timestamp": datetime.now(tz=timezone.utc),
    "connector_name": "my_connector",
    "rows_processed": load_info.rows,
    "bytes_processed": load_info.bytes,
    "files_processed": file_count,
}
```

#### 2. Velocity ⚡

**What we'll measure**:

- Pipeline execution time
- Records per second throughput
- Time to first byte
- End-to-end latency from source to destination

**Example metrics**:

```python
# Capture velocity metrics
velocity_metrics = {
    "timestamp": datetime.now(tz=timezone.utc),
    "connector_name": "my_connector",
    "execution_duration_seconds": load_info.duration,
    "throughput_rows_per_second": load_info.rows / load_info.duration,
}
```

#### 3. Variety 🔄

**What we'll measure**:

- Schema evolution events
- New tables/columns detected
- Data type changes
- Structural anomalies

**Example metrics**:

```python
# Capture variety metrics
variety_metrics = {
    "timestamp": datetime.now(tz=timezone.utc),
    "connector_name": "my_connector",
    "schema_version": schema.version,
    "table_count": len(schema.tables),
    "schema_evolved": schema_before.version != schema_after.version,
}
```

#### 4. Veracity ✅

**What we'll measure**:

- [Data quality](https://dlthub.com/docs/general-usage/schema-contracts) score
- Validation failures
- Null value rates
- Duplicate detection
- Data completeness

**Example metrics**:

```python
# Capture veracity metrics
veracity_metrics = {
    "timestamp": datetime.now(tz=timezone.utc),
    "connector_name": "my_connector",
    "validation_errors": validation_error_count,
    "null_rate": null_count / total_rows,
    "duplicate_rate": duplicate_count / total_rows,
    "completeness_score": complete_records / total_rows,
}
```

#### 5. Value 💎

**What we'll measure**:

- Pipeline success rate
- Data freshness (lag from source)
- Cost per GB ingested
- Business KPI impact

**Example metrics**:

```python
# Capture value metrics
value_metrics = {
    "timestamp": datetime.now(tz=timezone.utc),
    "connector_name": "my_connector",
    "success_rate": successful_runs / total_runs,
    "data_freshness_minutes": (now - max_source_timestamp).total_seconds() / 60,
    "cost_per_gb": compute_cost / (load_info.bytes / 1e9),
}
```

## 🔔 Alerting Strategy

### Teams Alerting

Every connector **must** send a :material-microsoft-teams: **Microsoft Teams** notification when a flow run **fails or crashes**.  The shared `alert` module (`prefect/alert.py`) provides everything needed — connectors only have to wire up two hook calls.

??? tip "How `alert.py` works"

    ```mermaid
    sequenceDiagram
        participant Prefect
        participant Hook as on_failure / on_crashed hook
        participant Alert as alert.py
        participant Teams as Teams Webhook

        Prefect->>Hook: flow run failed or crashed (flow, run, state)
        Hook->>Alert: _resolve_teams_params(run.parameters)
        Alert-->>Hook: (webhook_url, notify_users)
        Hook->>Alert: send_flow_alert(..., event="failure"|"crash")
        Alert->>Alert: collect Prefect runtime context
        Alert->>Teams: send Adaptive Card via webhook
        Teams-->>Alert: 200 OK
        Alert-->>Hook: {status_code, success, retries}
        Hook->>Hook: log result via flow_run_logger
    ```

    1. **`send_msteams_notification(connector_name, *, event)`** — factory that returns a Prefect `on_failure` or `on_crashed` hook with the connector name and event type baked in.
    2. **`_resolve_teams_params(parameters)`** — extracts `teams_webhook_url` and `teams_user_mentions` from the serialised flow-run parameters.  It checks a nested `config` dict first (single-config-object pattern), then falls back to top-level keys (multi-parameter pattern).
    3. **`send_flow_alert(...)`** — collects Prefect runtime context (flow run ID, name, deployment, duration, environment), renders a Teams Adaptive Card template, and sends it.  Catches `TeamsNotifierError` internally so an alert failure never masks the original flow event.

#### Wiring up a connector

Add `teams_webhook_url` and `teams_user_mentions` to your connector's config (or as top-level flow parameters), then register both hooks:

```python
from alert import send_msteams_notification

@flow(
    name="my-connector-flow",
    on_failure=[send_msteams_notification("my_connector", event="failure")],
    on_crashed=[send_msteams_notification("my_connector", event="crash")],
)
def my_connector_flow(config: MyConnectorConfig) -> LoadInfo:
    ...
```

No boilerplate wrapper function is needed.  The hook resolves Teams parameters automatically and is a safe no-op when `teams_webhook_url` is empty (useful for local development and tests).

The `event` argument controls the card appearance:

| `event` | Card title | Container style | Use with |
|---|---|---|---|
| `"failure"` | `[DIF] Connector Flow Failed` | `attention` (red) | `on_failure` |
| `"crash"` | `[DIF] Connector Flow Crashed` | `warning` (yellow) | `on_crashed` |

#### Config requirements

Your connector config (Pydantic model or flow parameters) must include:

| Field | Type | Default | Description |
|---|---|---|---|
| `teams_webhook_url` | `str` | `""` | Incoming Webhook URL for the Teams channel |
| `teams_user_mentions` | `list[dict[str, str]]` | `[]` | Users to `@mention` — each dict has `id` (UPN) and `name` keys |

#### Adaptive Card content

The alert card includes:

- Deployment name and inferred environment (PROD / QA / DEV)
- Flow name and run duration
- Direct link to the flow run in the Prefect UI
- Optional `error_details` for connector-specific error context
- `@mention` entries for the configured users

### Prefect Automations

Configure [:simple-prefect: Prefect alerts](https://docs.prefect.io/latest/automate/events/automations-triggers/) for:

- **Flow Failures**: Immediate notification when any flow fails
- **Long Running Flows**: Alert if execution exceeds expected duration
- **Repeated Failures**: Alert if same flow fails multiple times
- **State Transitions**: Track deployments moving to unhealthy states

### Future Alerting

Planned alert types:

- **Data Quality Alerts**: Notify on schema changes, validation failures
- **Volume Anomalies**: Alert on unexpected data volume changes
- **Freshness Alerts**: Notify if data becomes stale
- **Cost Alerts**: Warn about unexpected cost increases
- **SLA Violations**: Alert when pipelines miss SLA targets

## 📝 Monitoring Checklist

When deploying a new [connector](connector_structure.md), ensure:

- [ ] Comprehensive [:simple-prefect: logging](https://docs.prefect.io/latest/develop/logging/) implemented with appropriate levels
- [ ] Load metrics logged (rows, duration, tables)
- [ ] Teams alert wired via `on_failure=[send_msteams_notification("<connector_name>", event="failure")]` and `on_crashed=[send_msteams_notification("<connector_name>", event="crash")]`
- [ ] [:simple-prefect: Prefect alerts](https://docs.prefect.io/latest/automate/events/automations-triggers/) configured for failures
- [ ] Health check [:simple-prefect: flow](orchestration.md) implemented
- [ ] [Schema evolution](https://dlthub.com/docs/general-usage/schema-evolution) tracking in place
- [ ] Error handling logs errors with context
- [ ] Success/failure metrics captured

## 🔗 Related Resources

- [:simple-prefect: Prefect Documentation: Monitoring](https://docs.prefect.io/latest/ui/overview/)
- [`dlt` Documentation: Running in Production](https://dlthub.com/docs/running-in-production/running)
- [`dlt` Documentation: Pipeline Inspection](https://dlthub.com/docs/general-usage/dashboard)
- [Grafana Documentation](https://grafana.com/docs/)

---

**Status**: Current monitoring capabilities are production-ready. Enhanced Grafana-based monitoring is in development and will be documented as it becomes available.
