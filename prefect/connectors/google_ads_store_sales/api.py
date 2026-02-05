"""Google Ads API client and operation building functions.

This module provides helper functions for interacting with the Google Ads API,
including client creation, offline user data job management, and transaction
operations building.

Example:
    Creating a client and uploading transactions:

    ```python
    from api import (
        create_google_ads_client,
        create_offline_user_data_job,
        add_transactions_to_offline_user_data_job,
    )

    client = create_google_ads_client(config)
    job_resource_name = create_offline_user_data_job(client, service, config)
    add_transactions_to_offline_user_data_job(
        client, service, job_resource_name, transactions, config, state
    )
    ```

"""

from typing import TYPE_CHECKING

from config import GoogleAdsStoreSalesConfig
from google.ads.googleads.client import GoogleAdsClient
from google.ads.googleads.v23.services.services.offline_user_data_job_service import (
    OfflineUserDataJobServiceClient,
)
from google.ads.googleads.v23.services.types.offline_user_data_job_service import (
    AddOfflineUserDataJobOperationsRequest,
    AddOfflineUserDataJobOperationsResponse,
    OfflineUserDataJobOperation,
)
from models import ConsentStatus, GoogleAdsCredentials, StoreSalesTransaction
from state import FlowRunState
from utils import (
    generate_google_ads_config_dict,
    log_google_ads_failures,
)

from prefect import get_run_logger

if TYPE_CHECKING:
    from google.ads.googleads.v23.common.types import (
        UserData,
        UserIdentifier,
    )
    from google.ads.googleads.v23.resources.types import OfflineUserDataJob


def create_google_ads_client(
    config: GoogleAdsStoreSalesConfig,
) -> GoogleAdsClient:
    """Create and configure Google Ads API client.

    Args:
        config: Connector configuration with Google Ads credentials.

    Returns:
        Configured GoogleAdsClient instance.

    """
    logger = get_run_logger()

    # Load credentials from Prefect GoogleAdsCredentials block
    google_ads_creds = GoogleAdsCredentials.load(
        config.google_ads_config.credentials_block_name,
    )

    # Create Google Ads client
    credentials = generate_google_ads_config_dict(
        developer_token=google_ads_creds.developer_token.get_secret_value(),
        client_id=google_ads_creds.client_id,
        client_secret=google_ads_creds.client_secret.get_secret_value(),
        refresh_token=google_ads_creds.refresh_token,
        login_customer_id=google_ads_creds.login_customer_id,
        use_proto_plus=google_ads_creds.use_proto_plus,
    )

    client = GoogleAdsClient.load_from_dict(credentials, version="v23")
    logger.debug("Created Google Ads API client")

    return client


def create_offline_user_data_job(
    client: GoogleAdsClient,
    offline_user_data_job_service: OfflineUserDataJobServiceClient,
    config: GoogleAdsStoreSalesConfig,
) -> str:
    """Create an offline user data job for uploading store sales transactions.

    Args:
        client: Google Ads API client.
        offline_user_data_job_service: Google Ads API service client for
            offline user data jobs.
        config: Connector configuration.

    Returns:
        Resource name of the created offline user data job.

    """
    logger = get_run_logger()

    offline_user_data_job: OfflineUserDataJob = client.get_type(
        "OfflineUserDataJob",
    )
    offline_user_data_job.type_ = (
        client.enums.OfflineUserDataJobTypeEnum.STORE_SALES_UPLOAD_FIRST_PARTY
    )
    offline_user_data_job.store_sales_metadata.loyalty_fraction = (
        config.google_ads_config.loyalty_fraction
    )
    offline_user_data_job.store_sales_metadata.transaction_upload_fraction = (
        config.google_ads_config.transaction_upload_fraction
    )

    # Create the job
    create_offline_user_data_job_response = (
        offline_user_data_job_service.create_offline_user_data_job(
            customer_id=config.country_config.client_id,
            job=offline_user_data_job,
        )
    )
    offline_user_data_job_resource_name: str = (
        create_offline_user_data_job_response.resource_name
    )
    logger.info(
        "Created offline user data job: %s",
        offline_user_data_job_resource_name,
    )

    return offline_user_data_job_resource_name


def build_offline_user_data_job_operation(  # noqa: C901
    client: GoogleAdsClient,
    transaction: StoreSalesTransaction,
    customer_id: str,
    conversion_action_id: str,
) -> OfflineUserDataJobOperation:
    """Build a single UserData operation for the Google Ads API.

    Args:
        client: Google Ads API client.
        transaction: Validated transaction.
        customer_id: Google Ads customer ID.
        conversion_action_id: Google Ads conversion action ID.

    Returns:
        OfflineUserDataJobOperation for the transaction.

    """
    user_data_operation: OfflineUserDataJobOperation = client.get_type(
        "OfflineUserDataJobOperation",
    )
    user_data: UserData = user_data_operation.create

    # Add user identifiers
    if transaction.hashed_email:
        email_identifier: UserIdentifier = client.get_type("UserIdentifier")
        email_identifier.hashed_email = transaction.hashed_email
        user_data.user_identifiers.append(email_identifier)
    if transaction.hashed_mobile_phone:
        mobile_phone_identifier: UserIdentifier = client.get_type("UserIdentifier")
        mobile_phone_identifier.hashed_phone_number = transaction.hashed_mobile_phone
        user_data.user_identifiers.append(mobile_phone_identifier)
    if transaction.hashed_residential_phone:
        residential_phone_identifier: UserIdentifier = client.get_type("UserIdentifier")
        residential_phone_identifier.hashed_phone_number = (
            transaction.hashed_residential_phone
        )
        user_data.user_identifiers.append(residential_phone_identifier)
    if transaction.hashed_first_name:
        first_name_identifier: UserIdentifier = client.get_type("UserIdentifier")
        first_name_identifier.address_info.hashed_first_name = (
            transaction.hashed_first_name
        )
        user_data.user_identifiers.append(first_name_identifier)
    if transaction.hashed_last_name:
        last_name_identifier: UserIdentifier = client.get_type("UserIdentifier")
        last_name_identifier.address_info.hashed_last_name = (
            transaction.hashed_last_name
        )
        user_data.user_identifiers.append(last_name_identifier)
    if transaction.country:
        country_identifier: UserIdentifier = client.get_type("UserIdentifier")
        country_identifier.address_info.country_code = transaction.country
        user_data.user_identifiers.append(country_identifier)
    if transaction.zip_code:
        zip_code_identifier: UserIdentifier = client.get_type("UserIdentifier")
        zip_code_identifier.address_info.postal_code = transaction.zip_code
        user_data.user_identifiers.append(zip_code_identifier)
    if transaction.city:
        city_identifier: UserIdentifier = client.get_type("UserIdentifier")
        city_identifier.address_info.city = transaction.city
        user_data.user_identifiers.append(city_identifier)

    # Add transaction attribute
    user_data.transaction_attribute.conversion_action = client.get_service(
        "ConversionActionService",
    ).conversion_action_path(
        customer_id,
        conversion_action_id,
    )
    user_data.transaction_attribute.currency_code = transaction.conversion_currency
    user_data.transaction_attribute.transaction_amount_micros = (
        transaction.conversion_value_micros
    )
    user_data.transaction_attribute.transaction_date_time = (
        transaction.conversion_time_str
    )

    # Add consent
    if transaction.ad_personalization != ConsentStatus.UNSPECIFIED:
        user_data.consent.ad_personalization = client.enums.ConsentStatusEnum[
            transaction.ad_personalization.value
        ].value
    if transaction.ad_user_data != ConsentStatus.UNSPECIFIED:
        user_data.consent.ad_user_data = client.enums.ConsentStatusEnum[
            transaction.ad_user_data.value
        ].value

    return user_data_operation


def add_transactions_to_offline_user_data_job(  # noqa: PLR0913 - Complex function requires many parameters
    client: GoogleAdsClient,
    offline_user_data_job_service: OfflineUserDataJobServiceClient,
    job_resource_name: str,
    transactions: list[StoreSalesTransaction],
    config: GoogleAdsStoreSalesConfig,
    state: FlowRunState,
) -> None:
    """Add transactions to the offline user data job.

    Processes transactions in batches and uploads them to the Google Ads API.
    Mutates the provided state object with upload results.

    Args:
        client: Google Ads API client.
        offline_user_data_job_service: Google Ads API service client for
            offline user data jobs.
        job_resource_name: Resource name of the offline user data job.
        transactions: List of validated transactions to upload.
        config: Connector configuration.
        state: Flow run state object to mutate with results.

    """
    logger = get_run_logger()

    batch_size = config.google_ads_config.batch_size
    total_batches = (len(transactions) + batch_size - 1) // batch_size

    for batch_num, i in enumerate(range(0, len(transactions), batch_size), start=1):
        chunk = transactions[i : i + batch_size]
        batch_uploaded_start = state.uploaded_count
        operations = [
            build_offline_user_data_job_operation(
                client,
                txn,
                config.country_config.client_id,
                config.country_config.conversion_action_id,
            )
            for txn in chunk
        ]

        # Build request
        request: AddOfflineUserDataJobOperationsRequest = client.get_type(
            "AddOfflineUserDataJobOperationsRequest",
        )
        request.resource_name = job_resource_name
        request.operations = operations
        request.enable_partial_failure = config.google_ads_config.enable_partial_failure
        request.enable_warnings = config.google_ads_config.enable_warnings

        if config.google_ads_config.validate_only:
            request.validate_only = True

        # Execute
        response: AddOfflineUserDataJobOperationsResponse = (
            offline_user_data_job_service.add_offline_user_data_job_operations(
                request=request,
            )
        )

        # Handle partial failures
        if response.partial_failure_error:
            log_google_ads_failures(client, response.partial_failure_error)
            # Parse actual failure count from GoogleAdsFailure objects
            failure_count = 0
            for detail in response.partial_failure_error.details:
                google_ads_failure = client.get_type("GoogleAdsFailure")
                failure_instance = type(google_ads_failure).deserialize(detail.value)
                failure_count += len(failure_instance.errors)
            state.failed_count += failure_count
            state.uploaded_count += len(chunk) - failure_count
        else:
            state.uploaded_count += len(chunk)

        batch_uploaded = state.uploaded_count - batch_uploaded_start
        logger.info(
            "Batch %d/%d: %d of %d uploaded",
            batch_num,
            total_batches,
            batch_uploaded,
            len(chunk),
        )

    logger.info(
        "Completed: %d total uploaded, %d total failed",
        state.uploaded_count,
        state.failed_count,
    )
