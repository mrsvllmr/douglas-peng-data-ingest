"""Azure DevOps Pull Request Status Script.

This module provides functionality to post status updates to Azure DevOps pull requests.
It uses the Azure DevOps REST API to retrieve pipeline run information and post status
updates to pull requests when builds complete successfully.
"""

import json
import logging
import os
import sys
from dataclasses import dataclass
from typing import Any

import requests
from requests.auth import HTTPBasicAuth
from tenacity import RetryError, retry, stop_after_attempt, wait_fixed

HTTP_OK = 200
REQUEST_TIMEOUT = 30  # seconds

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)


class QAPipelineNotCompletedError(Exception):
    """Exception raised when the QA pipeline has not completed."""

    def __init__(self, status: str) -> None:
        """Initialize with pipeline status.

        Args:
            status: The current status of the pipeline

        """
        self.status = status
        super().__init__(f"QA pipeline is not completed. Current status: {status}")


class PipelineRunError(Exception):
    """Exception raised when there is an error retrieving pipeline run status."""

    def __init__(self, message: str) -> None:
        """Initialize with error message.

        Args:
            message: The error message

        """
        super().__init__(message)


@dataclass
class AzureDevOpsConfig:
    """Configuration for Azure DevOps API calls."""

    organization: str
    project: str
    auth_token: str
    pipeline_id: int
    repository_id: str | None = None
    pull_request_id: str | None = None
    iteration_id: str | None = None

    @classmethod
    def from_env(cls) -> "AzureDevOpsConfig":
        """Create configuration from environment variables.

        Returns:
            An AzureDevOpsConfig instance populated with values from environment
            variables

        Raises:
            SystemExit: If required environment variables are missing

        """
        auth_token = os.environ.get("SYSTEM_ACCESSTOKEN")
        if not auth_token:
            logger.error("SYSTEM_ACCESSTOKEN environment variable not set")
            sys.exit(1)

        system_uri = os.environ.get("SYSTEM_COLLECTIONURI", "dglecom")
        organization_name = system_uri.rstrip("/").split("/")[-1]
        project_name = os.environ.get("SYSTEM_TEAMPROJECT", "DataHub")
        repository_id = os.environ.get("BUILD_REPOSITORY_ID", None)
        pull_request_id = os.environ.get("SYSTEM_PULLREQUEST_PULLREQUESTID", None)
        iteration_id = os.environ.get("SYSTEM_PULLREQUEST_PULLREQUESTITERATION", None)
        pipeline_id = 1223

        return cls(
            organization=organization_name,
            project=project_name,
            auth_token=auth_token,
            repository_id=repository_id,
            pull_request_id=pull_request_id,
            iteration_id=iteration_id,
            pipeline_id=pipeline_id,
        )

    def log_config(self) -> None:
        """Log the configuration details."""
        logger.info(
            "Azure DevOps Config: organization=%s, project=%s, pipeline_id=%s",
            self.organization,
            self.project,
            self.pipeline_id,
        )
        if self.repository_id and self.pull_request_id:
            logger.info(
                "PR details: repository_id=%s, pull_request_id=%s",
                self.repository_id,
                self.pull_request_id,
            )


def get_latest_pipeline_run_status(
    config: AzureDevOpsConfig,
) -> dict[str, Any]:
    """Get the latest pipeline run status from Azure DevOps.

    Args:
        config: Azure DevOps configuration

    Returns:
        Dict containing run_id, status, and result of the latest pipeline run

    Raises:
        PipelineRunError: When there is an error fetching pipeline runs
        requests.exceptions.RequestException: When the HTTP request fails

    """
    url = (
        f"https://dev.azure.com/{config.organization}/{config.project}/"
        f"_apis/pipelines/{config.pipeline_id}/runs?api-version=7.1"
    )

    auth = HTTPBasicAuth("", config.auth_token)

    try:
        response = requests.get(url, auth=auth, timeout=REQUEST_TIMEOUT)

        if response.status_code != HTTP_OK:
            error_msg = (
                f"Failed to fetch pipeline runs ({response.status_code}): "
                f"{response.text}"
            )
            logger.exception(error_msg)
            raise PipelineRunError(error_msg)

        data = response.json()
        runs = data.get("value", [])

        if not runs:
            error_msg = "No runs found for pipeline."
            logger.exception(error_msg)
            raise PipelineRunError(error_msg)

        latest_run = runs[0]
        return {
            "run_id": latest_run.get("id"),
            "status": latest_run.get("state"),
            "result": latest_run.get("result"),
        }
    except requests.exceptions.RequestException as e:
        logger.exception("Request failed")
        error_msg = f"Request failed: {e!s}"
        raise PipelineRunError(error_msg) from e


def post_pr_status(config: AzureDevOpsConfig, status: dict[str, Any]) -> bool:
    """Post a pull request status to Azure DevOps.

    Posts a succeeded status when the build is completed successfully.

    Args:
        config: Azure DevOps configuration with repository and PR IDs
        status: Dictionary containing run status information including `run_id` and
            `result`

    Returns:
        Boolean indicating success or failure

    """
    logger.info(
        "Posting PR status update for repository_id=%s, pull_request_id=%s",
        config.repository_id,
        config.pull_request_id,
    )

    url = (
        f"https://dev.azure.com/{config.organization}/{config.project}/_apis/git/"
        f"repositories/{config.repository_id}/pullRequests/{config.pull_request_id}/"
        f"iterations/{config.iteration_id}/statuses?api-version=7.1"
    )

    if status["result"] in ("succeeded", "failed"):
        pr_status = status["result"]
    else:
        pr_status = "error"

    status_data = {
        "state": pr_status,
        "description": f"Latest QA build {pr_status} (Build {status['run_id']}).",
        "context": {
            "name": "Azure Pipelines",
            "genre": "Continuous Integration",
        },
        "targetUrl": f"https://dev.azure.com/{config.organization}/{config.project}/_build/results?buildId={status['run_id']}&view=results",
    }

    auth = HTTPBasicAuth("", config.auth_token)
    headers = {"Content-Type": "application/json"}

    try:
        response = requests.post(
            url,
            auth=auth,
            headers=headers,
            data=json.dumps(status_data),
            timeout=REQUEST_TIMEOUT,
        )
    except requests.exceptions.RequestException:
        logger.exception("Request failed")
        return False
    else:
        if response.status_code == HTTP_OK:
            logger.info(
                "Successfully posted PR status update (Status code: %s)",
                response.status_code,
            )
            return True

        logger.error(
            "Failed to post PR status update (Status code: %s): %s",
            response.status_code,
            response.text,
        )
        return False


@retry(wait=wait_fixed(300), stop=stop_after_attempt(3))
def main() -> None:
    """Entry point for the script."""
    config = AzureDevOpsConfig.from_env()
    config.log_config()

    try:
        run_status = get_latest_pipeline_run_status(config)

        if run_status["status"] == "completed":
            logger.info("Pipeline run is completed, posting PR status update.")
            result = post_pr_status(config, run_status)

            if result:
                logger.info("PR status update successfully posted")
                sys.exit(0)
            else:
                logger.error("Failed to post PR status update")
                sys.exit(1)
        else:
            status = run_status.get("status", "unknown")
            logger.warning(
                "QA pipeline run status is '%s', not posting PR status. "
                "Script will retry in 5 minutes.",
                status,
            )
            raise QAPipelineNotCompletedError(status)

    except PipelineRunError:
        logger.exception(
            "Pipeline error occurred. Script will retry in 5 minutes.",
        )
        raise


if __name__ == "__main__":
    try:
        main()
    except RetryError:
        logger.exception(
            "All retry attempts have been exhausted. The QA pipeline has not completed "
            "within the expected time frame. You must wait for the QA pipeline to "
            "complete in 'succeeded' state and then manually rerun this step.",
        )
        sys.exit(1)
