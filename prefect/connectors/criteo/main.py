"""Criteo Retail Media data extraction and loading module.

This module provides functionality to extract data from the Criteo Retail Media API
and load it into a Snowflake database. It includes functions for authenticating with
the API, retrieving account and line item data, generating reports, and handling
data processing and loading.

The main entry point is the load_data_to_snowflake flow which orchestrates the
entire ETL process.
"""

import hashlib
import time
from collections.abc import Generator
from datetime import datetime, timedelta, timezone

import dlt
import dlt.pipeline
from alert import send_msteams_notification
from config import CriteoAPIClient, SnowflakeConfig

from prefect import flow, task
from prefect.logging import get_run_logger


def split_list_into_chunks(lst: list, chunk_size: int = 20) -> list:
    """Split a list into chunks of a specified size."""
    return [lst[i : i + chunk_size] for i in range(0, len(lst), chunk_size)]


def add_hash_keys_to_records(records: list, merge_key: list) -> None:
    """Add MD5 hash keys to each record based on specified fields.

    Creates a hash key by combining values from specified fields,
    handling NULL values consistently. The hash is added to each record
    under the 'merge_hash_key' field for use as a primary key.

    Args:
        records: List of record dictionaries to process
        merge_key: List of field names to include in the hash

    Returns:
        None - Records are modified in place

    """
    if not records or not isinstance(records, list):
        return

    for record in records:
        key_values = []
        for field in merge_key:
            value = record.get(field)
            key_values.append(str(value) if value is not None else "NULL")

        combined = "|".join(key_values)
        hash_value = hashlib.md5(combined.encode("utf-8")).hexdigest()  # noqa: S324

        record["merge_hash_key"] = hash_value


def generate_date_windows(
    window_size: int = 30,
    start_date: str | None = None,
    end_date: str | None = None,
    *,
    full_refresh: bool = False,
) -> list[tuple[str, str]]:
    """Generate date ranges for report queries."""
    today = datetime.now().replace(hour=0, minute=0, second=0, microsecond=0)  # noqa: DTZ005

    # Determine start and end dates
    if not start_date:
        if full_refresh:
            start_date = today.replace(year=today.year - 3)
        else:
            start_date = today - timedelta(days=window_size)
    else:
        start_date = datetime.strptime(start_date, "%Y-%m-%d")  # noqa: DTZ007

    end_date = today if not end_date else datetime.strptime(end_date, "%Y-%m-%d")  # noqa: DTZ007

    # Create windows
    date_windows = []
    current_start = start_date

    while current_start <= end_date:
        current_end = min(current_start + timedelta(days=window_size - 1), end_date)
        date_windows.append(
            (current_start.strftime("%Y-%m-%d"), current_end.strftime("%Y-%m-%d")),
        )
        current_start = current_end + timedelta(days=1)

    return date_windows


def check_report_status(
    report_ids: str | list,
    api_client: CriteoAPIClient,
    *,
    integration_test: bool = False,
) -> dict:
    """Check the status of reports by their IDs using the API client.

    Args:
        report_ids: A list of report IDs or a single report ID to check
        api_client: An initialized CriteoAPIClient instance
        integration_test: When True, only performs one attempt per report

    Returns:
        dict: Dictionary mapping report IDs to tuples of (is_ready, row_count)

    """
    logger = get_run_logger()

    # Handle single report ID
    if isinstance(report_ids, str):
        report_ids = [report_ids]

    # Make sure we're working with a list of strings, not a list of lists
    if report_ids and isinstance(report_ids[0], list):
        report_ids = [item for sublist in report_ids for item in sublist]

    results = {}
    attempts = {report_id: 0 for report_id in report_ids}  # noqa: C420
    pending_reports = list(report_ids)

    base_wait_time = 30
    current_wait = base_wait_time
    max_wait = 600

    while pending_reports:
        for report_id in list(pending_reports):
            report_status_url = f"reports/{report_id}/status"
            report_status = api_client.get_json(endpoint=report_status_url)
            report_attributes = (
                report_status.get("data", {}).get("attributes", {})
                if report_status
                else {}
            )
            status = report_attributes.get("status")

            attempts[report_id] += 1
            if status == "success":
                row_count = report_attributes.get("rowCount", 0)
                results[report_id] = (True, row_count)
                pending_reports.remove(report_id)
                logger.info("Report %s is ready with %s rows", report_id, row_count)
            elif status == "failure":
                logger.error("Report %s failed to generate", report_id)
                results[report_id] = (False, 0)
                pending_reports.remove(report_id)
            elif status == "pending":
                logger.info("Report %s is still pending", report_id)
            else:
                logger.warning("Report %s has unknown status: %s", report_id, status)
                pending_reports.remove(report_id)

        if pending_reports:
            current_wait = min(current_wait * 2, max_wait)
            logger.info(
                "Waiting %s seconds before checking %s pending reports again",
                current_wait,
                len(pending_reports),
            )
            time.sleep(current_wait if not integration_test else 1)
    return results


def filter_line_items_by_date_range(
    line_items: list,
    start_date_str: str,
    end_date_str: str,
    *,
    integration_test: bool = False,
) -> list:
    """Filter line items based on a specified date range.

    This function filters a list of line items to include only those whose date ranges
    overlap with the specified date range. The start date is adjusted backward by
    two weeks to include items that might have started earlier but are still relevant.
    The function extends the start date by 2 weeks backward for filtering.

    Args:
        line_items (list): A list of line item data where each item is expected to
                          have at least 4 elements, with the 3rd element (index 2)
                          being the start date and the 4th element (index 3) being
                          the end date (or None if ongoing).
        start_date_str (str): The start date of the filtering range in format
                             'YYYY-MM-DD'.
        end_date_str (str): The end date of the filtering range in format
                           'YYYY-MM-DD'.
        integration_test (bool): If True, limits the output to 10 items for testing.

    Returns:
        list: A list of line item IDs (from index 0 of each item) that fall within
             the date range.

    """
    start_date = datetime.strptime(start_date_str, "%Y-%m-%d").replace(
        tzinfo=timezone.utc,  # noqa: UP017
    )
    end_date = datetime.strptime(end_date_str, "%Y-%m-%d").replace(
        tzinfo=timezone.utc,  # noqa: UP017
    )

    start_date = start_date - timedelta(weeks=2)

    filtered_items = []
    logger = get_run_logger()

    for item in line_items:
        if len(item) < 4 or not item[2]:  # noqa: PLR2004
            continue

        item_start_str = item[2]
        item_end_str = (
            item[3] if item[3] else datetime.now(tz=timezone.utc).strftime("%Y-%m-%d")  # noqa: UP017
        )

        try:
            item_start = datetime.strptime(
                item_start_str,
                "%Y-%m-%d",
            ).replace(tzinfo=timezone.utc)  # noqa: UP017
            item_end = datetime.strptime(
                item_end_str,
                "%Y-%m-%d",
            ).replace(tzinfo=timezone.utc)  # noqa: UP017

            if item_start <= end_date and item_end >= start_date:
                filtered_items.append(item[0])
        except ValueError as e:
            logger.warning("Error parsing date for item %s: %s", item[0], str(e))

    if integration_test:
        filtered_items = filtered_items[:10]
        logger.info("Integration test mode: Limiting to 10 line items for date range")

    logger.info(
        "Filtered line items from %s to %s: %s",
        start_date_str,
        end_date_str,
        len(filtered_items),
    )
    return filtered_items


@task(name="get_account_ids")
def get_account_ids(api_client: CriteoAPIClient) -> list[str]:
    """Retrieve all account IDs accessible with the provided credentials.

    Args:
        api_client: Initialized CriteoAPIClient instance

    Returns:
        list: List of account IDs

    """
    account_ids = []
    account_data = api_client.get_paginated_results(endpoint="accounts")
    for account_entry in account_data:
        account_id = account_entry.get("id", [])
        account_ids.append(account_id)
    return account_ids


@task(name="get_campaign_budget")
def get_campaign_budget(  # noqa: C901, PLR0912
    api_client: CriteoAPIClient,
    account_ids: list[str],
    *,
    integration_test: bool = False,
) -> Generator[list, None, None]:
    """Fetch campaign budget data for all specified accounts.

    Calculates total budget and remaining budget for preferred campaigns by
    aggregating data from their associated line items.

    Args:
        api_client: Initialized Criteo API client
        account_ids: List of account IDs to process
        integration_test: When True, processes limited data for testing

    Yields:
        list[dict]: List of campaign budget data with standardized format

    """
    logger = get_run_logger()
    campaign_data = []

    # For testing, use only the first account
    if integration_test and account_ids:
        logger.info("Integration test mode: Processing only the first account")
        account_ids = [account_ids[0]]

    # Collect campaign data from all accounts
    for account_id in account_ids:
        campaign_url = f"accounts/{account_id}/campaigns"
        account_data = api_client.get_paginated_results(endpoint=campaign_url)

        # For testing, limit to just 2 campaigns per account
        if account_data:
            if integration_test and len(account_data) > 2:  # noqa: PLR2004
                logger.info(
                    "Integration test mode: Limiting to 2 campaigns per account",
                )
                campaign_data.extend(account_data[:2])
            else:
                campaign_data.extend(account_data)

    # Process each campaign to extract budget information
    campaign_budget = []
    for campaign in campaign_data:
        campaign_id = campaign.get("id")

        # Skip this campaign ID as it doesnt work
        if campaign_id == "698178987693215744":
            continue

        # Extract basic campaign data
        campaign_type = campaign.get("attributes", {}).get("type")
        budget = campaign.get("attributes", {}).get("budget", 0)
        budget_remaining = campaign.get("attributes", {}).get("budgetRemaining", 0)

        # For preferred campaigns, sum up budgets from all line items
        if campaign_type == "preferred":
            preferred_data = api_client.get_paginated_results(
                endpoint=f"campaigns/{campaign_id}/preferred-line-items",
            )

            if preferred_data:
                # Calculate total budget and remaining budget across all line items
                total_budget = 0
                total_remaining = 0

                for item in preferred_data:
                    budget_value = item.get("attributes", {}).get("budget")
                    remaining_value = item.get("attributes", {}).get("budgetRemaining")

                    # Add values if they exist
                    if budget_value is not None:
                        total_budget += budget_value
                    if remaining_value is not None:
                        total_remaining += remaining_value

                if preferred_data:
                    budget = total_budget
                    budget_remaining = total_remaining

        # Add processed campaign to results
        campaign_budget.append(
            {
                "campaign_id": str(campaign_id),
                "budget": float(budget if budget is not None else 0),
                "budget_remaining": float(
                    budget_remaining if budget_remaining is not None else 0,
                ),
            },
        )

        # For testing, stop after processing 2 campaigns
        if integration_test and len(campaign_budget) >= 2:  # noqa: PLR2004
            logger.info("Integration test mode: Processed 2 campaigns, stopping")
            break

    yield campaign_budget


def create_report_payload(  # noqa: PLR0913
    batch_id: list[str],
    start_date: str,
    end_date: str,
    metrics: list[str] | None,
    dimensions: list[str] | None,
    report_type: str | None,
    timezone_for_report: str | None,
) -> dict:
    """Create payload for report API requests.

    Args:
        batch_id: Line item IDs for the report
        start_date: Start date in YYYY-MM-DD format
        end_date: End date in YYYY-MM-DD format
        metrics: List of metrics to collect or None
        dimensions: List of dimensions to collect or None
        report_type: Predefined report type or None
        timezone_for_report: Timezone string or None

    Returns:
        dict: API request payload

    """
    payload = {
        "data": {
            "attributes": {
                "format": "json",
                "endDate": end_date,
                "ids": batch_id,
                "startDate": start_date,
            },
        },
    }

    if report_type:
        payload["data"]["attributes"]["reportType"] = report_type
    else:
        payload["data"]["attributes"]["metrics"] = metrics
        payload["data"]["attributes"]["dimensions"] = dimensions

    if timezone_for_report:
        payload["data"]["attributes"]["timeZone"] = timezone_for_report

    return payload


@task(name="get_report_ids")
def get_report_ids(  # noqa: PLR0913
    line_item_ids: list[str] | str,
    api_client: CriteoAPIClient,
    *,
    start_date: str | None = None,
    end_date: str | None = None,
    metrics: list[str] | None = None,
    dimensions: list[str] | None = None,
    report_type: str | None = None,
    batch_size: int = 40,
    deepest_recursion: bool = False,
    timezone_for_report: str | None = None,
) -> list[tuple[str, list[str]]]:
    """Request report generation for specified line items and date range.

    Handles API rate limits and authentication token refreshing.

    Args:
        line_item_ids: List of line item IDs or single line item ID to include in report
        api_client: Initialized CriteoAPIClient instance
        start_date: Start date for report in YYYY-MM-DD format
        end_date: End date for report in YYYY-MM-DD format
        metrics: Optional list of metrics to include
        dimensions: Optional list of dimensions to include
        report_type: Optional predefined report type
        batch_size: Maximum number of line items per API request
        deepest_recursion: Flag for deepest recursion mode
        timezone_for_report: Timezone string for the report

    Returns:
        list: List of tuples containing (report_id, associated_line_item_ids)

    """
    logger = get_run_logger()
    if isinstance(line_item_ids, str):
        line_item_ids = [line_item_ids]

    i = 0
    report_ids_list = []
    report_id_url_endpoint = "reports/line-items"

    if deepest_recursion:
        batch_id = line_item_ids
        logger.info("Using deepest recursion with all line items: %s", batch_id)

        payload = create_report_payload(
            batch_id=batch_id,
            start_date=start_date,
            end_date=end_date,
            metrics=metrics,
            dimensions=dimensions,
            report_type=report_type,
            timezone_for_report=timezone_for_report,
        )

        report_response = api_client.post_json(
            endpoint=report_id_url_endpoint,
            data=payload,
        )

        report_id = report_response.get("data", {}).get("id")
        report_ids_list.append((report_id, batch_id))
        return report_ids_list

    while i < len(line_item_ids):
        batch_id = line_item_ids[i : i + batch_size]
        logger.info("Current batch of line item IDs: %s", batch_id)

        payload = create_report_payload(
            batch_id=batch_id,
            start_date=start_date,
            end_date=end_date,
            metrics=metrics,
            dimensions=dimensions,
            report_type=report_type,
            timezone_for_report=timezone_for_report,
        )

        report_response = api_client.post_json(
            endpoint=report_id_url_endpoint,
            data=payload,
        )

        logger.debug("Report response: %s", report_response)

        report_id = report_response.get("data", {}).get("id")
        report_ids_list.append((report_id, batch_id))
        i += batch_size

    return report_ids_list


@task(name="get_full_report")
@dlt.resource(merge_key="merge_hash_key", write_disposition="merge")
def get_full_report(  # noqa: C901, D417, PLR0912, PLR0913, PLR0915
    report_ids_list: list[str],
    line_item_ids: list[str] | None = None,
    api_client: CriteoAPIClient = None,
    start_date: str | None = None,
    end_date: str | None = None,
    metrics: list[str] | None = None,
    dimensions: list[str] | None = None,
    report_type: str | None = None,
    counter: int = 0,
    merge_key: list | None = None,
    *,
    integration_test: bool = False,
    timezone_for_report: str | None = None,
) -> Generator[list, None, None]:
    """Retrieve report data for each report ID.

    Implements retry logic for reports not ready and rate limit handling.
    Handles large reports (>100,000 records) by splitting line items
    into smaller batches.

    Args:
        report_ids_list: List of report IDs to fetch ID tuples from get_report_ids
        line_item_ids: Optional list of line item IDs for report generation
        api_version: API version string
        config: Configuration object for token refresh
        start_date: Start date for report in YYYY-MM-DD format
        end_date: End date for report in YYYY-MM-DD format
        metrics: Optional list of metrics to include
        dimensions: Optional list of dimensions to include
        report_type: Optional predefined report type
        counter: Internal counter for recursive calls
        timezone_for_report: Timezone string for the report

    Yields:
        list: Report data as a list of records

    """
    logger = get_run_logger()
    logger.info("Starting to get full report (recursion level: %s)", counter)

    if counter == 1:
        logger.info("Setting batch size to 2 for recursion level 1")
        batch_size = 2
    elif counter == 2:  # noqa: PLR2004
        logger.info("Setting batch size to 1 for recursion level > 1")
        batch_size = 1
    elif counter > 2:  # noqa: PLR2004
        logger.info(
            "Recursion level > 2, stopping further recursion to avoid infinite loop",
        )
        new_date_windows = generate_date_windows(
            start_date=start_date,
            end_date=end_date,
            window_size=5,
            full_refresh=False,
        )
        logger.info("Generated new date windows: %s", new_date_windows)

        all_report_ids = []
        for window_start, window_end in new_date_windows:
            # Report für dieses Fenster anfordern
            window_report_id = get_report_ids(
                line_item_ids=line_item_ids,
                api_client=api_client,
                start_date=window_start,
                end_date=window_end,
                metrics=metrics,
                dimensions=dimensions,
                report_type=report_type,
                batch_size=1,
                deepest_recursion=True,
                timezone_for_report=timezone_for_report,
            )

            all_report_ids.extend(window_report_id)

        for report_id, batch_line_items in all_report_ids:  # noqa: B007
            # Prüfe Report-Status - KORREKTE VERSION
            report_statuses = check_report_status(
                report_ids=report_id,
                api_client=api_client,
                integration_test=integration_test,
            )

            # Hole Status und Row Count für diese Report-ID aus dem Dictionary
            report_ready, row_count = report_statuses.get(report_id, (False, 0))

            if report_ready and row_count > 0:
                logger.info(
                    "Processing report %s with %s records",
                    report_id,
                    row_count,
                )

                # Report abrufen
                report_url = f"reports/{report_id}/output"
                response = api_client.get_json(endpoint=report_url)
                add_hash_keys_to_records(response, merge_key)
                logger.info(
                    "Successfully retrieved data for report %s (%s records)",
                    report_id,
                    len(response),
                )
                yield response

            else:
                logger.info("No data found for report %s", report_id)

        return

    else:
        batch_size = 30
        logger.info("Setting batch size to %s for initial call", batch_size)

    if line_item_ids:
        report_ids = get_report_ids(
            line_item_ids=line_item_ids,
            api_client=api_client,
            start_date=start_date,
            end_date=end_date,
            metrics=metrics,
            dimensions=dimensions,
            report_type=report_type,
            batch_size=batch_size,
            deepest_recursion=False,
            timezone_for_report=timezone_for_report,
        )
    else:
        report_ids = report_ids_list

    splitted_line_items = []

    report_statuses = check_report_status(
        report_ids=[r[0] for r in report_ids],  # Extract just the ID strings
        api_client=api_client,
        integration_test=integration_test,
    )

    for report_id, batch_line_items in report_ids:
        if report_id in report_statuses:
            status_info = report_statuses[report_id]
            report_ready, row_count = status_info

            if not report_ready:
                logger.info("Report %s not ready, skipping", report_id)
                continue

            if row_count >= 100000:  # noqa: PLR2004
                logger.info(
                    "Report %s has %s rows (>=100,000) - "
                    "splitting %s line items into smaller chunks %s",
                    report_id,
                    row_count,
                    len(batch_line_items),
                    batch_line_items,
                )

                splitted_line_items.extend(batch_line_items)
                logger.info(
                    "splitted list %s with len %s",
                    splitted_line_items,
                    len(splitted_line_items),
                )

                continue
            elif row_count == 0:
                logger.info("Report is ready but it contains no data, skipping")
                continue

            # Normale Verarbeitung für Reports unter 100.000 Einträge
            logger.info(
                "Processing report %s with %s records",
                report_id,
                row_count if row_count is not None else "unknown",
            )

            report_url = f"reports/{report_id}/output"
            response = api_client.get_json(endpoint=report_url)
            add_hash_keys_to_records(response, merge_key)

            if response and isinstance(response, list) and len(response) > 0:
                logger.info(
                    "Successfully retrieved data for report ID %s (%s records)",
                    report_id,
                    len(response),
                )

                yield response
            else:
                logger.info("No data found for report ID: %s", report_id)
                break

    if splitted_line_items:
        # End of retry loop for this report
        yield from get_full_report(
            report_ids_list=None,
            line_item_ids=splitted_line_items,
            api_client=api_client,
            start_date=start_date,
            end_date=end_date,
            metrics=metrics,
            dimensions=dimensions,
            report_type=report_type,
            counter=counter + 1,
            merge_key=merge_key,
            integration_test=integration_test,
            timezone_for_report=timezone_for_report,
        )
    # End of processing all reports
    logger.info("Completed processing reports at recursion level %s", counter)


@task(name="get_line_item_ids")
def get_line_item_ids(
    api_client: CriteoAPIClient,
    account_ids: list[str],
    *,
    integration_test: bool = False,
) -> list:
    """Retrieve line item IDs for all specified accounts.

    Args:
        api_client: An initialized CriteoAPIClient instance.
        account_ids: List of account IDs to process.
        integration_test: When True, limits to first two accounts for testing.

    Returns:
        list: List of tuples containing line item data (ID, status, startDate, endDate).

    """
    logger = get_run_logger()
    line_item_ids = []
    if integration_test and account_ids:
        account_ids = account_ids[:2]
        logger.info(
            "Integration test mode: Using only first two account: %s",
            account_ids,
        )

    for account_id in account_ids:
        line_item_url = f"accounts/{account_id}/line-items"
        line_item_data = api_client.get_paginated_results(endpoint=line_item_url)
        for line_item in line_item_data:
            line_item_ids.append(  # noqa: PERF401
                (
                    str(line_item.get("id")),
                    line_item.get("attributes").get("status"),
                    line_item.get("attributes").get("startDate"),
                    line_item.get("attributes").get("endDate"),
                ),
            )

    return line_item_ids


@flow(
    name="load_data_to_snowflake",
    on_failure=[send_msteams_notification("criteo", event="failure")],
    on_crashed=[send_msteams_notification("criteo", event="crash")],
)
def load_data_to_snowflake(  # noqa: PLR0913, D417
    client_id: str,
    tables: dict,
    api_version: str = "2025-07",
    *,
    full_refresh: bool,
    integration_test: bool = False,
    target_database: str = "stg_dev",
    timezone_for_report: str | None,
    start_date: str | None = None,
    end_date: str | None = None,
    teams_webhook_url: str = "",  # noqa: ARG001
    teams_user_mentions: list[dict[str, str]] | None = None,  # noqa: ARG001
) -> None:
    """Orchestrate extraction of Criteo Retail Media data and load into Snowflake.

    This flow performs the following operations:
    1. Authenticates with the Criteo API using the provided client credentials
    2. Retrieves all accessible account IDs
    3. Extracts campaign budget data for all accounts
    4. Collects line item IDs for reporting
    5. Generates appropriate date windows for data extraction
    6. For each date window:
       - Requests report generation for line items
       - Retrieves and processes report data
       - Loads the data into Snowflake

    The flow handles API rate limiting, authentication token refreshing, and implements
    retry logic for failed requests. Data is loaded into separate tables in Snowflake
    for campaign budgets and detailed line item reports.

    Args:
        client_id: Criteo API client ID for authentication
        tables: Dictionary defining report configurations (metrics, dimensions, etc.)
        api_version: API version string, defaults to "2025-07"
        full_refresh: When True, extracts data for the past year; otherwise only
            recent data
        integration_test: When True, limits data extraction for testing purposes
        target_database: Snowflake target database name, defaults to "stg_dev"
        timezone_for_report: Timezone string for report generation
        start_date: Optional start date for data extraction in 'YYYY-MM-DD' format
        end_date: Optional end date for data extraction in 'YYYY-MM-DD' format

    Returns:
        None

    Raises:
        Exception: If authentication fails or critical API operations cannot be
            completed

    """
    logger = get_run_logger()

    # Set up table names and schemas based on execution mode
    if integration_test:
        campaign_table_name = "criteo_budget_test"
        destination_schema = "criteo_test"
    else:
        campaign_table_name = "criteo_budget"
        destination_schema = "criteo"

    # Initialize API client with authentication
    api_client = CriteoAPIClient(client_id=client_id, api_version=api_version)

    # Set up Snowflake connection
    snowflake_auth = SnowflakeConfig(target_database=target_database)
    snowflake_auth.set_snowflake_credentials()

    # Initialize data pipeline
    pipeline = dlt.pipeline(
        pipeline_name="criteo_pipeline_v14",
        destination="snowflake",
        dataset_name=destination_schema,
    )

    # Step 1: Retrieve all account IDs accessible with provided credentials
    account_ids = get_account_ids(api_client=api_client)
    logger.info("Account IDs: %s", account_ids)

    # Step 2: Extract and load campaign budget data
    # This always uses replace to ensure we have the latest budget information
    load_info = pipeline.run(
        data=get_campaign_budget(
            api_client=api_client,
            account_ids=account_ids,
            integration_test=integration_test,
        ),
        table_name=campaign_table_name,
        write_disposition="replace",
    )
    logger.info("Finished loading campaign budget data: %s", load_info)

    # Step 3: Retrieve all line item IDs for reports
    all_line_item_ids = get_line_item_ids(
        api_client=api_client,
        account_ids=account_ids,
        integration_test=integration_test,
    )
    logger.info("Total line items retrieved: %s", len(all_line_item_ids))

    # Step 4: Generate date windows for data extraction
    # In full_refresh mode, this will create windows going back 3 years
    # In normal mode, it will only include recent data
    date_window = generate_date_windows(
        full_refresh=full_refresh,
        start_date=start_date,
        end_date=end_date,
    )

    # For testing, only use the most recent window
    if integration_test:
        date_window = [date_window[-1]]
        logger.info("Integration test mode: Using only the most recent date window")
    logger.info("Generated date windows: %s", date_window)

    # Step 5: Process each table configuration
    for table_name, table_properties in tables.items():
        # Extract table configuration parameters
        metrics = table_properties.get("metrics")
        dimensions = table_properties.get("dimensions")
        report_type = table_properties.get("report_type")
        merge_key = table_properties.get("merge_key")

        # Track if this is the first window for full refresh mode
        first_window_processed = False

        # Step 6: Process each date window
        for date in date_window:
            start_date, end_date = date[0], date[1]

            # Filter line items to those active in this date range
            filtered_line_item_ids = filter_line_items_by_date_range(
                line_items=all_line_item_ids,
                start_date_str=start_date,
                end_date_str=end_date,
                integration_test=integration_test,
            )

            # Skip if no line items are found for this date range
            if not filtered_line_item_ids:
                logger.info(
                    "No line items found for date range %s, skipping this window",
                    date,
                )
                continue

            # Determine write disposition - for full refresh, first window uses replace
            write_disposition = "merge"
            if full_refresh and not first_window_processed:
                write_disposition = "replace"
                logger.info(
                    "Full refresh mode: Using 'replace' for first date"
                    " window of table %s",
                    table_name,
                )
                first_window_processed = True

            logger.info("Processing date window: %s", date)

            # Step 7: Fetch and load report data
            load_info = pipeline.run(
                data=get_full_report(
                    report_ids_list=None,
                    line_item_ids=filtered_line_item_ids,
                    api_client=api_client,
                    start_date=start_date,
                    end_date=end_date,
                    metrics=metrics,
                    dimensions=dimensions,
                    report_type=report_type,
                    counter=0,
                    merge_key=merge_key,
                    integration_test=integration_test,
                    timezone_for_report=timezone_for_report,
                ),
                table_name=table_name,
                write_disposition=write_disposition,
            )

            logger.info("Finished loading data for window %s: %s", date, load_info)

    logger.info("Completed Criteo data extraction and loading process")
