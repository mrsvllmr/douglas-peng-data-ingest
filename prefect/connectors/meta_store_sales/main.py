"""Main flow for Meta Store Sales connector.

This module orchestrates the extraction of offline store sales from Snowflake
and sends them to Meta's Conversions API for offline event tracking.

Flow steps:
1. Load cursor from state (last processed timestamp)
2. Fetch orders from Snowflake after cursor
3. Transform Snowflake rows to Meta events
4. Send events to Meta API in batches
5. Update cursor and save state
6. Create Prefect artifact with run metrics
"""

from __future__ import annotations

import json
from datetime import datetime

from alert import send_msteams_notification
from api import MetaConversionsAPIClient
from config import (
    MetaApiConfig,
    MetaStoreConfig,
    SnowflakeSourceConfig,
    SnowflakeStateConfig,
)
from models import (
    ContentItem,
    CustomData,
    MetaEvent,
    MetaEventBatch,
    StoreData,
    UserData,
)
from prefect_snowflake import SnowflakeConnector
from pydantic import ValidationError
from snowflake.connector.cursor import DictCursor
from state import RunMetrics, StateManager

from prefect import flow, get_run_logger, task
from prefect.artifacts import create_table_artifact


@task(retries=2, retry_delay_seconds=30)
def fetch_orders_from_snowflake(
    snowflake_connector: SnowflakeConnector,
    config: MetaStoreConfig,
    cursor_value: datetime | None,
) -> list[dict]:
    """Fetch orders from Snowflake after cursor.

    Args:
        snowflake_connector: Snowflake connector instance.
        config: Meta Store Sales configuration.
        cursor_value: Last processed timestamp (None for initial run).

    Returns:
        List of Snowflake rows.

    """
    logger = get_run_logger()

    # Build WHERE clause based on cursor
    if cursor_value is None:
        # Initial run - use start_date
        cursor_condition = f"CONVERSION_TIME >= '{config.start_date}'"
        logger.info(
            "Fetching orders from start_date: %s",
            config.start_date,
        )
    else:
        # Incremental run - use cursor
        cursor_condition = f"CONVERSION_TIME > '{cursor_value}'"
        logger.info(
            "Fetching orders after cursor: %s",
            cursor_value,
        )

    # Build query — config values (database, schema, table, limit) are trusted;
    # country is user-configurable and passed as a bound parameter to prevent
    # SQL injection.
    query = f"""
        SELECT
            ORDER_ID,
            CONVERSION_TIME,
            EMAIL,
            MOBILE_PHONE_NUMBER,
            FIRST_NAME,
            LAST_NAME,
            COUNTRY,
            CONVERSION_VALUE,
            CONVERSION_CURRENCY,
            STORE_DATA,
            PURCHASE_CONTENTS
        FROM {config.snowflake_source.database}.{config.snowflake_source.table_schema}.{
        config.snowflake_source.table
    }
        WHERE {cursor_condition}
            AND COUNTRY = %(country)s
        ORDER BY CONVERSION_TIME ASC
    """  # noqa: S608

    # Add LIMIT clause if fetch_batch_size is set
    if config.snowflake_source.fetch_batch_size is not None:
        query += f" LIMIT {config.snowflake_source.fetch_batch_size}"

    rows = snowflake_connector.fetch_all(
        query,
        parameters={"country": config.country},
        cursor_type=DictCursor,
    )

    logger.info("Fetched %d orders from Snowflake", len(rows))
    return rows


@task
def transform_to_events(
    rows: list[dict],
) -> tuple[list[MetaEvent], RunMetrics]:
    """Transform Snowflake rows to MetaEvent objects.

    Args:
        rows: Snowflake rows.

    Returns:
        Tuple of (valid_events_list, metrics).

    """
    logger = get_run_logger()

    metrics = RunMetrics()
    metrics.increment_events_processed(len(rows))

    valid_events: list[MetaEvent] = []

    for row in rows:
        try:
            # Extract and convert fields
            order_id = row.get("ORDER_ID")
            conversion_time = row.get("CONVERSION_TIME")
            email = row.get("EMAIL")
            phone = row.get("MOBILE_PHONE_NUMBER")
            first_name = row.get("FIRST_NAME")
            last_name = row.get("LAST_NAME")
            country = row.get("COUNTRY")
            value = row.get("CONVERSION_VALUE")
            currency = row.get("CONVERSION_CURRENCY")
            store_data_raw = row.get("STORE_DATA")
            purchase_contents_raw = row.get("PURCHASE_CONTENTS")

            # Convert datetime to Unix timestamp
            if isinstance(conversion_time, datetime):
                event_time = int(conversion_time.timestamp())
            else:
                # If already int, use as is
                event_time = int(conversion_time)

            # Parse and create StoreData if present
            store_data = None
            if store_data_raw:
                try:
                    store_data_dict = (
                        json.loads(store_data_raw)
                        if isinstance(store_data_raw, str)
                        else store_data_raw
                    )
                    store_data = StoreData(
                        store_code=store_data_dict.get("store_code"),
                    )
                except (json.JSONDecodeError, KeyError) as e:
                    logger.warning(
                        "Failed to parse STORE_DATA for order %s: %s",
                        order_id,
                        str(e),
                    )

            # Parse and create ContentItems if present
            contents = None
            if purchase_contents_raw:
                try:
                    contents_list = (
                        json.loads(purchase_contents_raw)
                        if isinstance(purchase_contents_raw, str)
                        else purchase_contents_raw
                    )
                    contents = [
                        ContentItem(
                            id=item.get("id"),
                            quantity=item.get("quantity"),
                            item_price=item.get("price"),
                            brand=item.get("brand"),
                        )
                        for item in contents_list
                    ]
                except (json.JSONDecodeError, TypeError) as e:
                    logger.warning(
                        "Failed to parse PURCHASE_CONTENTS for order %s: %s",
                        order_id,
                        str(e),
                    )

            # Create UserData
            user_data = UserData(
                em=[email] if email else None,
                ph=[phone] if phone else None,
                fn=first_name,
                ln=last_name,
                country=country,
            )

            # Create CustomData
            custom_data = CustomData(
                value=float(value),
                currency=str(currency).upper(),
                order_id=order_id,
                store_data=store_data,
                contents=contents,
            )

            # Create MetaEvent
            event = MetaEvent(
                event_name="Purchase",
                event_time=event_time,
                event_id=order_id,
                action_source="physical_store",
                user_data=user_data,
                custom_data=custom_data,
            )

            valid_events.append(event)

        except (ValidationError, ValueError, TypeError) as e:
            # Log validation error and increment invalid counter
            logger.warning(
                "Failed to create event for order %s: %s",
                row.get("ORDER_ID", "UNKNOWN"),
                str(e),
            )
            metrics.increment_invalid_events()

    logger.info(
        "Transformed %d valid events (%d invalid)",
        len(valid_events),
        metrics.invalid_events,
    )

    return valid_events, metrics


@task
def send_events_batch(
    events: list[MetaEvent],
    api_client: MetaConversionsAPIClient,
    config: MetaStoreConfig,
) -> int:
    """Send events to Meta API in batches.

    Internal retry logic in MetaConversionsAPIClient handles transient errors.
    Task-level retries removed to prevent duplicate event submissions.

    Args:
        events: List of MetaEvent objects.
        api_client: Meta Conversions API client.
        config: Meta Store Sales configuration.

    Returns:
        Total number of events sent.

    """
    logger = get_run_logger()

    if not events:
        logger.info("No events to send")
        return 0

    batch_size = config.meta_api.api_batch_size
    total_sent = 0

    # Split events into batches
    for i in range(0, len(events), batch_size):
        batch_events = events[i : i + batch_size]
        batch = MetaEventBatch(data=batch_events)

        logger.info(
            "Sending batch %d/%d with %d events",
            (i // batch_size) + 1,
            (len(events) + batch_size - 1) // batch_size,
            len(batch_events),
        )

        # Send batch to API
        response = api_client.send_events(batch)

        # Track metrics
        events_received = response.get("events_received", len(batch_events))
        total_sent += events_received

        logger.info(
            "Batch sent successfully: %d events received",
            events_received,
        )

    logger.info("Total events sent: %d", total_sent)
    return total_sent


@task
def create_run_artifact(
    metrics: RunMetrics,
    config: MetaStoreConfig,
    status: str,
    cursor_before: datetime | None = None,
    cursor_after: datetime | None = None,
) -> None:
    """Create Prefect table artifact with run metrics.

    Args:
        metrics: Run metrics.
        config: Meta Store Sales configuration.
        status: Run status (SUCCESS or FAILED).
        cursor_before: Cursor value before this run.
        cursor_after: Cursor value after this run.

    """
    # Calculate success rate
    success_rate = (
        (metrics.events_sent / metrics.events_processed * 100)
        if metrics.events_processed > 0
        else 0
    )

    # Build table data with metrics only
    table_data = [
        {"Metric": "events_processed", "Value": str(metrics.events_processed)},
        {"Metric": "events_sent", "Value": str(metrics.events_sent)},
        {"Metric": "invalid_events", "Value": str(metrics.invalid_events)},
        {"Metric": "success_rate_pct", "Value": f"{success_rate:.1f}"},
        {"Metric": "api_calls_made", "Value": str(metrics.api_calls_made)},
        {"Metric": "batches_processed", "Value": str(metrics.batches_processed)},
    ]

    # Build markdown description with country, status, and cursors
    cursor_before_str = cursor_before.isoformat() if cursor_before else "Initial Run"
    cursor_after_str = cursor_after.isoformat() if cursor_after else "N/A"

    description = (
        f"🌍 Country: **{config.country}**\n"
        f"{'✅' if status == 'SUCCESS' else '❌'} Status: **{status}**\n\n"
        f"⏮️ Cursor Before: `{cursor_before_str}`\n"
        f"⏭️ Cursor After: `{cursor_after_str}`"
    )

    create_table_artifact(
        key=f"meta-store-sales-{config.country.lower()}-summary",
        table=table_data,
        description=description,
    )


@flow(
    name="meta-store-sales",
    description="Send offline store sales to Meta Conversions API",
    version="1.0.0",
    on_failure=[send_msteams_notification("meta_store_sales", event="failure")],
    on_crashed=[send_msteams_notification("meta_store_sales", event="crash")],
)
def send_store_sales_to_meta(
    config: MetaStoreConfig,
) -> None:
    """Send store sales to Meta Conversions API.

    Args:
        config: Meta Store Sales configuration.

    """
    logger = get_run_logger()

    try:
        # Load Snowflake connector
        connector_name = config.snowflake_source.connector_block_name
        logger.info("Loading Snowflake connector: %s", connector_name)
        snowflake_connector = SnowflakeConnector.load(connector_name)

        # Initialize state manager
        state_manager = StateManager(
            country=config.country,
            state_config=config.snowflake_state,
        )

        # Load cursor
        logger.info("Loading cursor for country: %s", config.country)
        cursor_value = state_manager.load_cursor()

        # Verify start_date if no cursor
        if cursor_value is None and config.start_date is None:
            msg = "start_date is required when no cursor exists"
            raise ValueError(msg)  # noqa: TRY301

        # Initialize Meta API client
        logger.info("Initializing Meta Conversions API client")
        api_client = MetaConversionsAPIClient(config.meta_api)
        api_client._load_credentials()  # noqa: SLF001

        # Fetch orders from Snowflake
        logger.info("Fetching orders from Snowflake")
        rows = fetch_orders_from_snowflake(
            snowflake_connector=snowflake_connector,
            config=config,
            cursor_value=cursor_value,
        )

        # Check if any orders fetched
        if not rows:
            logger.info("No new orders to process")
            return

        # Transform to events
        logger.info("Transforming %d rows to events", len(rows))
        events, metrics = transform_to_events(
            rows=rows,
        )

        # Send events to Meta API
        if events:
            logger.info("Sending %d events to Meta API", len(events))
            total_sent = send_events_batch(
                events=events,
                api_client=api_client,
                config=config,
            )

            # Update metrics
            metrics.increment_events_sent(total_sent)
            batch_size = config.meta_api.api_batch_size
            num_calls = (len(events) + batch_size - 1) // batch_size
            metrics.increment_api_calls(num_calls)
            metrics.increment_batches(num_calls)

        # Get last order's CONVERSION_TIME as new cursor
        last_order = rows[-1]
        new_cursor = last_order["CONVERSION_TIME"]

        # Convert to datetime if not already
        if not isinstance(new_cursor, datetime):
            new_cursor = datetime.fromisoformat(str(new_cursor))

        # Save cursor
        logger.info("Saving cursor: %s", new_cursor)
        state_manager.save_cursor(new_cursor)

        # Create success artifact
        logger.info("Creating success artifact")
        create_run_artifact(
            metrics=metrics,
            config=config,
            status="SUCCESS",
            cursor_before=cursor_value,
            cursor_after=new_cursor,
        )

        logger.info("Flow completed successfully")

    except Exception:
        # Create failure artifact
        logger.exception("Flow failed")

        # Create metrics if not already exists
        if "metrics" not in locals():
            metrics = RunMetrics()

        create_run_artifact(
            metrics=metrics,
            config=config,
            status="FAILED",
            cursor_before=cursor_value if "cursor_value" in locals() else None,
            cursor_after=None,
        )

        # Re-raise exception
        raise


if __name__ == "__main__":
    """Run flow for local debugging."""
    from datetime import UTC

    # Example configuration for testing
    test_config = MetaStoreConfig(
        country="DE",
        meta_api=MetaApiConfig(
            credentials_block_name="meta-credentials-de",
            test_event_code="TEST73242",
            api_batch_size=1000,
            max_retries=3,
        ),
        snowflake_source=SnowflakeSourceConfig(
            connector_block_name="snowflake-meta-store-sales-connector-dev",
            database="DATA_SUPPLY_QA",
            table_schema="ADSALES",
            table="DM_DATA_SUPPLY__ADSALES_META_DATA",
            fetch_batch_size=10,
        ),
        snowflake_state=SnowflakeStateConfig(
            connector_block_name="snowflake-meta-store-sales-connector-dev",
            database="DATA_SUPPLY_QA",
            table_schema="ADSALES",
            table="META_CONNECTOR_STATE",
        ),
        start_date=datetime(2026, 3, 4, tzinfo=UTC),
    )

    send_store_sales_to_meta(test_config)
