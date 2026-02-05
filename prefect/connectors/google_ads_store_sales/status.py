"""Google Ads offline user data job status checking.

This module provides functions to check and poll the status of
Google Ads offline user data jobs.
"""

from config import GoogleAdsStoreSalesConfig
from google.ads.googleads.client import GoogleAdsClient
from google.ads.googleads.v23.resources.types import OfflineUserDataJob
from google.ads.googleads.v23.services.services.google_ads_service import (
    GoogleAdsServiceClient,
)
from tenacity import (
    retry,
    retry_if_result,
    stop_after_delay,
    wait_fixed,
)

from prefect import get_run_logger, task


def _get_job_status(
    googleads_service: GoogleAdsServiceClient,
    customer_id: str,
    job_resource_name: str,
) -> tuple[str, OfflineUserDataJob]:
    """Query Google Ads API for job status.

    Args:
        googleads_service: Google Ads service client.
        customer_id: Google Ads customer ID.
        job_resource_name: Job resource name to query.

    Returns:
        Tuple of (status_name, offline_user_data_job).

    """
    query = f"""
        SELECT
          offline_user_data_job.resource_name,
          offline_user_data_job.id,
          offline_user_data_job.status,
          offline_user_data_job.type,
          offline_user_data_job.failure_reason
        FROM offline_user_data_job
        WHERE offline_user_data_job.resource_name = '{job_resource_name}'
    """  # noqa: S608

    search_results = list(
        googleads_service.search(customer_id=customer_id, query=query),
    )
    if not search_results:
        msg = f"Job not found: {job_resource_name}"
        raise ValueError(msg)

    googleads_row = search_results[0]
    job = googleads_row.offline_user_data_job
    return job.status.name, job


def _poll_until_terminal_status(
    googleads_service: GoogleAdsServiceClient,
    customer_id: str,
    job_resource_name: str,
    timeout_seconds: int,
    interval_seconds: int,
) -> tuple[str, OfflineUserDataJob]:
    """Poll job status until terminal state or timeout.

    Uses tenacity to retry until status is not PENDING/RUNNING.

    Args:
        googleads_service: Google Ads service client.
        customer_id: Google Ads customer ID.
        job_resource_name: Job resource name to poll.
        timeout_seconds: Maximum polling duration.
        interval_seconds: Wait time between polls.

    Returns:
        Tuple of (final_status_name, offline_user_data_job).

    """
    logger = get_run_logger()

    @retry(
        stop=stop_after_delay(timeout_seconds),
        wait=wait_fixed(interval_seconds),
        retry=retry_if_result(lambda result: result[0] in {"PENDING", "RUNNING"}),
    )
    def _check_with_retry() -> tuple[str, OfflineUserDataJob]:
        status, job = _get_job_status(googleads_service, customer_id, job_resource_name)

        if status in {"PENDING", "RUNNING"}:
            logger.info(
                "Job status: Still %s (ID: %s). Waiting %ds before next check...",
                status,
                job.id,
                interval_seconds,
            )
        elif status == "FAILED":
            logger.error(
                "Job status: FAILED (ID: %s). Failure reason: %s",
                job.id,
                job.failure_reason,
            )
        elif status == "SUCCESS":
            logger.info("Job status: SUCCESS (ID: %s)", job.id)
        else:
            logger.warning(
                "Job status: %s (ID: %s). Unexpected status encountered.",
                status,
                job.id,
            )
        return status, job

    return _check_with_retry()


@task(name="Check Job Status")
def check_job_status(
    client: GoogleAdsClient,
    offline_user_data_job_resource_name: str,
    config: GoogleAdsStoreSalesConfig,
) -> str:
    """Retrieve, check, and log the status of the offline user data job.

    Polls the job status until it reaches a terminal state (SUCCESS, FAILED)
    or until the configured timeout is reached.

    Args:
        client: An initialized Google Ads API client.
        offline_user_data_job_resource_name: The resource name of the job whose
            status you wish to check.
        config: Connector configuration with job status polling settings.

    Returns:
        Final job status string (SUCCESS, FAILED, etc.).

    Raises:
        RuntimeError: If the job failed.
        Exception: If status polling failed or timed out.

    """
    logger = get_run_logger()

    googleads_service: GoogleAdsServiceClient = client.get_service("GoogleAdsService")

    timeout_seconds = config.google_ads_config.job_status_check_timeout * 60
    interval_seconds = config.google_ads_config.job_status_check_interval * 60

    logger.info(
        "Polling job status (timeout: %dm, interval: %dm)",
        config.google_ads_config.job_status_check_timeout,
        config.google_ads_config.job_status_check_interval,
    )

    try:
        status, job = _poll_until_terminal_status(
            googleads_service,
            config.country_config.client_id,
            offline_user_data_job_resource_name,
            timeout_seconds,
            interval_seconds,
        )

        # Handle terminal states
        if status == "FAILED":
            logger.error(
                "Offline user data job FAILED. Reason: %s",
                job.failure_reason,
            )
            msg = f"Google Ads job failed: {job.failure_reason}"
            raise RuntimeError(msg)  # noqa: TRY301 - Simple raise is clearer here

        if status == "SUCCESS":
            logger.info("Offline user data job completed successfully")
        else:
            logger.warning(
                "Job has %s status (expected SUCCESS or FAILED)",
                status,
            )

        return status  # noqa: TRY300 - Return placement is intentional

    except RuntimeError:
        # Re-raise job failures
        raise
    except Exception:
        # Timeout or other error during polling
        logger.exception(
            "Job status check failed or timed out. "
            "Use Google Ads UI or GAQL to check status manually.",
        )
        raise
