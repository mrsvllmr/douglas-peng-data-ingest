"""Google Ads Store Sales connector - Prefect flow and tasks.

This module provides the main Prefect flow and tasks for extracting store sales
transaction data from Snowflake and uploading it to Google Ads API for offline
conversion tracking.

Example:
    Running the flow:

    ```python
    from main import google_ads_store_sales_flow
    from config import CountryConfig

    result = google_ads_store_sales_flow(
        env="DEV",
        source_config={
            "snowflake_block_name": "snowflake-google-ads-store-sales-connector-dev",
        },
        google_ads_config={
            "credentials_block_name": "google-ads-credentials",
        },
        country_mapping={
            "DE": {"client_id": "1234567890", "enabled": True},
            "FR": {"client_id": "0987654321", "enabled": False},
        },
    )
    ```

"""

from datetime import UTC, datetime
from typing import Any, Literal

from alert import send_msteams_notification
from api import (
    add_transactions_to_offline_user_data_job,
    create_google_ads_client,
    create_offline_user_data_job,
)
from config import (
    CountryConfig,
    GoogleAdsConfig,
    GoogleAdsStoreSalesConfig,
    SnowflakeSourceConfig,
    StateTrackingConfig,
)
from models import StoreSalesTransaction
from prefect_snowflake import SnowflakeConnector
from pydantic import ValidationError
from state import FlowRunState, FlowRunStatus
from status import check_job_status
from utils import (
    build_snowflake_query,
    configure_google_ads_logging,
    map_consent_status,
)

from prefect import flow, get_run_logger, task
from prefect.artifacts import create_table_artifact


@task(name="Fetch Store Sales Data from Snowflake")
def fetch_snowflake_data(
    config: GoogleAdsStoreSalesConfig,
    snowflake_connector: SnowflakeConnector,
    last_cursor: datetime | None,
) -> list[dict[str, Any]]:
    """Fetch new store sales transactions from Snowflake.

    Args:
        config: Connector configuration.
        snowflake_connector: Prefect Snowflake connector block.
        last_cursor: Last processed cursor value for incremental loading.

    Returns:
        List of raw transaction dictionaries from Snowflake.

    """
    logger = get_run_logger()

    source = config.source_config
    full_table = f"{source.database}.{source.schema_name}.{source.table_name}"

    query = build_snowflake_query(
        source=source,
        country_code=config.country_config.country_code,
        last_cursor=last_cursor,
        max_rows=source.max_rows,
    )

    if source.max_rows:
        logger.info("Limiting query to %d rows", source.max_rows)

    logger.info("Executing query against %s", full_table)

    with (
        snowflake_connector.get_connection() as connection,
        connection.cursor() as cursor,
    ):
        cursor.execute(query)
        headers = [col.name for col in cursor.description]

        all_rows = []
        while True:
            # Repeated fetch* calls using the same operation will
            # skip re-executing and instead return the next set of results
            new_rows = cursor.fetchmany()
            if len(new_rows) == 0:
                break
            all_rows.append(new_rows)

    logger.info(
        "Fetched %d rows from Snowflake",
        sum(len(group) for group in all_rows),
    )

    # Flatten all_rows and convert tuples to dicts using headers
    transactions = []
    for row_group in all_rows:
        transactions.extend(dict(zip(headers, row, strict=False)) for row in row_group)

    logger.info(
        "Converted %d transactions to dictionaries",
        len(transactions),
    )
    return transactions


@task(name="Validate and Transform Transactions")
def validate_and_transform(
    raw_transactions: list[dict[str, Any]],
) -> tuple[list[StoreSalesTransaction], list[dict[str, Any]]]:
    """Validate transactions and transform to API format.

    Args:
        raw_transactions: Raw transaction dictionaries from Snowflake.

    Returns:
        Tuple of (valid_transactions, invalid_transactions).

    """
    logger = get_run_logger()

    valid_transactions: list[StoreSalesTransaction] = []
    invalid_transactions: list[dict[str, Any]] = []

    for raw in raw_transactions:
        try:
            transaction = StoreSalesTransaction(
                # PII fields are already SHA-256 hashed in Snowflake
                hashed_email=raw.get("EMAIL"),
                hashed_first_name=raw.get("FIRST_NAME"),
                hashed_last_name=raw.get("LAST_NAME"),
                hashed_mobile_phone=raw.get("MOBILE_PHONE_NUMBER"),
                hashed_residential_phone=raw.get("RESIDENTIAL_PHONE_NUMBER"),
                # Non-PII fields
                city=raw.get("CITY"),
                country=raw.get("COUNTRY"),
                zip_code=raw.get("ZIP"),
                conversion_name=raw.get("CONVERSION_NAME"),
                conversion_time=raw.get("CONVERSION_TIME"),
                conversion_value=raw.get("CONVERSION_VALUE"),
                conversion_currency=raw.get("CONVERSION_CURRENCY"),
                ad_personalization=map_consent_status(raw.get("AD_PERSONALIZATION")),
                ad_user_data=map_consent_status(raw.get("AD_USER_DATA")),
            )

            if transaction.has_valid_identifier():
                valid_transactions.append(transaction)
            else:
                invalid_transactions.append(
                    {
                        "raw": raw,
                        "error": "No valid identifier (email, phone, or name+address)",
                    },
                )

        except ValidationError as e:
            for error in e.errors():
                field = ".".join(str(loc) for loc in error["loc"])
                error_type = error["type"]
                error_message = error["msg"]
                input_value = str(error.get("input", "N/A"))[:100]

                logger.warning(
                    "Field validation error for field: %s.\n"
                    "Error Type: %s\n Error Message: %s\n Input: %s",
                    field,
                    error_type,
                    error_message,
                    input_value,
                )

            invalid_transactions.append({"raw": raw, "error": str(e)})

    logger.info(
        "Validated %d transactions: %d valid, %d invalid",
        len(raw_transactions),
        len(valid_transactions),
        len(invalid_transactions),
    )

    return valid_transactions, invalid_transactions


@task(name="Upload to Google Ads API", retries=2, retry_delay_seconds=60)
def upload_to_google_ads(
    transactions: list[StoreSalesTransaction],
    config: GoogleAdsStoreSalesConfig,
    state: FlowRunState,
) -> None:
    """Upload transactions to Google Ads API.

    Orchestrates the complete upload process: creates Google Ads client,
    creates offline user data job, adds transactions, runs job, and checks status.
    Mutates the provided state object with upload results (uploaded_count,
    failed_count, job_resource_name).

    Args:
        transactions: List of validated transactions to upload.
        config: Connector configuration with country_config and google_ads_config.
        state: Flow run state object to mutate with results.

    """
    logger = get_run_logger()

    # Create Google Ads client
    client = create_google_ads_client(config)

    offline_user_data_job_service = client.get_service("OfflineUserDataJobService")

    # Create offline user data job
    job_resource_name = create_offline_user_data_job(
        client,
        offline_user_data_job_service,
        config,
    )
    state.job_resource_name = job_resource_name

    # Add transactions to the job
    add_transactions_to_offline_user_data_job(
        client,
        offline_user_data_job_service,
        job_resource_name,
        transactions,
        config,
        state,
    )

    # Run the offline user data job and poll status.
    # Both are skipped in validate_only mode: the job is never persisted by Google's
    # API when validate_only=True, so there is nothing to run or poll.
    if not config.google_ads_config.validate_only:
        offline_user_data_job_service.run_offline_user_data_job(
            resource_name=job_resource_name,
        )
        logger.info("Started offline user data job: %s", job_resource_name)

        check_job_status(
            client,
            job_resource_name,
            config,
        )
    else:
        logger.info("Validate-only mode: skipping job run and status check")

    logger.info(
        "Upload complete: %d uploaded, %d failed",
        state.uploaded_count,
        state.failed_count,
    )


@task(name="Create Upload Artifact")
def create_upload_artifact(state: FlowRunState) -> None:
    """Create Prefect artifact with upload statistics.

    Args:
        state: Flow run state containing all upload statistics.

    """
    # Build summary table (single row for single-country runs)
    table_data = [
        {
            "Country": state.country_code,
            "Client ID": state.client_id,
            "Fetched": state.transactions_fetched,
            "Uploaded": state.uploaded_count,
            "Failed": state.failed_count,
            "Invalid": state.invalid_count,
            "Total Value": state.total_conversion_value,
            "Validate Only": state.validate_only,
        },
    ]

    create_table_artifact(
        key=f"google-ads-store-sales-{datetime.now(tz=UTC).strftime('%Y-%m-%d-%H-%M-%S')}",
        table=table_data,
        description=state.to_artifact_description(),
    )


@flow(
    name="Google Ads Store Sales Upload",
    on_failure=[send_msteams_notification("google_ads_store_sales", event="failure")],
    on_crashed=[send_msteams_notification("google_ads_store_sales", event="crash")],
)
def google_ads_store_sales_flow(  # noqa: PLR0913, D417
    source_config: SnowflakeSourceConfig,
    state_config: StateTrackingConfig,
    google_ads_config: GoogleAdsConfig,
    country_config: CountryConfig,
    env: Literal["DEV", "QA", "PROD"] = "DEV",
    teams_webhook_url: str = "",  # noqa: ARG001
    teams_user_mentions: list[dict[str, str]] | None = None,  # noqa: ARG001
) -> dict[str, Any]:
    """Upload store sales to Google Ads.

    Extract store sales transaction data from Snowflake for a single country,
    validate and transform it, and upload to the Google Ads API
    for offline conversion tracking.

    Args:
        env: Environment (DEV, QA, PROD).
        source_config: Snowflake source configuration.
        state_config: State tracking configuration.
        google_ads_config: Google Ads API configuration.
        country_config: Country-specific configuration with country_code,
            client_id, conversion_action_id, and account_name.

    Returns:
        Summary dict with upload statistics.

    """
    logger = get_run_logger()

    # Build configuration
    config = GoogleAdsStoreSalesConfig(
        env=env,
        source_config=source_config,
        state_config=state_config,
        google_ads_config=google_ads_config,
        country_config=country_config,
    )

    # Configure Google Ads API logging
    configure_google_ads_logging(config.log_level)

    logger.info(
        "Starting Google Ads Store Sales upload (env=%s, country=%s, validate_only=%s)",
        config.env,
        config.country_config.country_code,
        config.google_ads_config.validate_only,
    )

    # Get Snowflake connection
    snowflake_connector = SnowflakeConnector.load(
        config.source_config.snowflake_block_name,
    )

    # Initialize state (loads previous cursor from Snowflake)
    state = FlowRunState.load_from_snowflake(
        state_config=config.state_config,
        snowflake_connector=snowflake_connector,
        country_code=config.country_config.country_code,
        client_id=config.country_config.client_id,
        validate_only=config.google_ads_config.validate_only,
    )

    # Fetch data using previous cursor from state
    raw_transactions = fetch_snowflake_data(
        config,
        snowflake_connector,
        state.previous_cursor,
    )

    if not raw_transactions:
        logger.error(
            "No new transactions to process. "
            "Check if there is new data in Snowflake "
            "or if the cursor field is configured correctly.",
        )
        state.mark_completed("no_data")
        return state.to_result_dict()

    # Update state with fetched data info
    state.transactions_fetched = len(raw_transactions)
    state.new_cursor = max(
        txn.get(config.source_config.cursor_field) for txn in raw_transactions
    )

    # Validate and transform
    valid_transactions, invalid_transactions = validate_and_transform(raw_transactions)
    state.invalid_count = len(invalid_transactions)
    state.total_conversion_value = round(
        sum(txn.conversion_value for txn in valid_transactions),
        2,
    )

    if not valid_transactions:
        logger.warning(
            "No valid transactions after validation. Check logs for details.",
        )
        state.mark_completed("no_valid_data")
        state.save_to_snowflake(config.state_config, snowflake_connector)
        return state.to_result_dict()

    # Upload the transactions (mutates state with results)
    status: FlowRunStatus = "failed"  # Ensure status is always bound in finally
    try:
        upload_to_google_ads(
            transactions=valid_transactions,
            config=config,
            state=state,
        )
        # Determine final status and mark completed
        status = "success" if state.failed_count == 0 else "partial_failure"
    except Exception:
        logger.exception("Upload to Google Ads failed")
        status = "failed"
        raise
    finally:
        state.mark_completed(status)
        # Create artifact
        create_upload_artifact(state)
        # Save state to Snowflake (skips if validate_only)
        state.save_to_snowflake(config.state_config, snowflake_connector)

    logger.info(
        "Completed: %d transactions uploaded, %d failed",
        state.uploaded_count,
        state.failed_count,
    )

    return state.to_result_dict()


if __name__ == "__main__":
    google_ads_store_sales_flow.serve(
        name="google-ads-store-sales-flow",
        parameters={
            "env": "DEV",
            "source_config": {
                "snowflake_block_name": (
                    "snowflake-google-ads-store-sales-connector-dev"
                ),
                "database": "DATA_SUPPLY_QA",
                "max_rows": 3,
                "start_date": "2026-02-01T00:00:00Z",
            },
            "state_config": {
                "database": "DATA_SUPPLY_QA",
            },
            "google_ads_config": {
                "credentials_block_name": "google-ads-credentials",
                "validate_only": True,
            },
            "country_config": {
                "country_code": "NL",
                "client_id": "3717720780",
                "account_name": "Douglas NL MCC",
                "conversion_action_id": "1068572600",
            },
        },
    )
