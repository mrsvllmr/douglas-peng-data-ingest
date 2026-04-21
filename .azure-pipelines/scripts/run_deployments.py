"""Script to run Prefect deployments concurrently and wait for their completion."""

import argparse
import asyncio
import sys
from typing import Any
from uuid import UUID

from prefect import get_client
from prefect.client.schemas import FlowRun
from prefect.client.schemas.filters import DeploymentFilter, DeploymentFilterName
from prefect.logging import get_logger

logger = get_logger("list_deployments")

_PREFECT_URL_REWRITES = (
    (
        "http://prefect-server.prefect-stg.svc.cluster.local:4200",
        "https://prefect-stg.svc.dglecom.net",
    ),
    (
        "http://prefect-server.prefect-prd.svc.cluster.local:4200",
        "https://prefect.svc.dglecom.net",
    ),
)


def _rewrite_prefect_urls(text: str) -> str:
    for internal, public in _PREFECT_URL_REWRITES:
        text = text.replace(internal, public)
    return text


async def list_deployments(
    deployment_filter_arg: str | None = None,
) -> list[dict[str, Any]]:
    """List all Prefect deployments with optional filtering.

    Args:
        deployment_filter_arg: Optional filter by deployment name

    Returns:
        List of deployment information

    """
    filter_dict = {}

    if deployment_filter_arg:
        deployment_filter_name: DeploymentFilterName = DeploymentFilterName(
            like_=deployment_filter_arg,
        )
        deployment_filter: DeploymentFilter = DeploymentFilter(
            name=deployment_filter_name,
        )
        filter_dict["deployment_filter"] = deployment_filter

    async with get_client() as client:
        kwargs = filter_dict if filter_dict else {}
        deployments = await client.read_deployments(**kwargs)

        return [
            {
                "id": str(deployment.id),
                "name": deployment.name,
                "tags": getattr(deployment, "tags", []),
                "created": deployment.created,
                "updated": deployment.updated,
            }
            for deployment in deployments
        ]


async def poll_multiple_flow_runs(
    flow_run_ids: list[str],
    timeout: int = 1800,  # noqa: ASYNC109
    poll_interval: int = 10,
) -> list[FlowRun]:
    """Poll multiple flow runs until all reach terminal states.

    Args:
        flow_run_ids: List of flow run IDs to poll
        timeout: Maximum time to wait in seconds
        poll_interval: Time between polls in seconds

    Returns:
        List of completed flow runs

    Raises:
        TimeoutError: If timeout is exceeded

    """
    async with get_client() as client:
        start_time = asyncio.get_event_loop().time()
        pending_ids = set(flow_run_ids)
        completed_runs = {}

        while pending_ids:
            elapsed = asyncio.get_event_loop().time() - start_time
            if elapsed >= timeout:
                msg = f"{len(pending_ids)} flow runs did not complete within {timeout}s"
                raise TimeoutError(msg)

            for flow_run_id in list(pending_ids):
                flow_run = await client.read_flow_run(UUID(flow_run_id))

                if flow_run.state and flow_run.state.is_final():
                    completed_runs[flow_run_id] = flow_run
                    pending_ids.remove(flow_run_id)
                    logger.info(
                        "Flow run %s completed with state: %s",
                        flow_run_id,
                        flow_run.state.name,
                    )

            if pending_ids:
                await asyncio.sleep(poll_interval)

        return [completed_runs[str(fid)] for fid in flow_run_ids]


async def create_and_wait_for_flow_run(
    deployments: list[dict[str, Any]],
    timeout: int = 1800,  # noqa: ASYNC109
) -> list[FlowRun]:
    """Create flow runs for deployments concurrently and wait for their completion.

    Args:
        deployments: List of deployment dictionaries to run
        timeout: Maximum time to wait for each flow run to complete (in seconds)

    Returns:
        List of completed flow runs

    """
    async with get_client() as client:
        flow_runs = [
            await client.create_flow_run_from_deployment(
                deployment_id=deployment["id"],
            )
            for deployment in deployments
        ]

        for flow_run in flow_runs:
            flow_run_id = str(flow_run.id)
            base_url = str(client.api_url).replace("/api", "")
            flow_run_url = _rewrite_prefect_urls(
                f"{base_url}flow-runs/flow-run/{flow_run_id}",
            )
            logger.info(
                "Created flow run %s for deployment %s",
                flow_run_id,
                flow_run.deployment_id,
            )
            logger.info("Flow run URL: %s", flow_run_url)

    flow_run_ids = [str(flow_run.id) for flow_run in flow_runs]
    return await poll_multiple_flow_runs(
        flow_run_ids=flow_run_ids,
        timeout=timeout,
        poll_interval=10,
    )


async def rerun_until_terminal_state(
    deployments: list[dict[str, Any]],
) -> list[FlowRun]:
    """Verify deployments they reach terminal states.

    This function verifies that all flows reach a terminal state. It will retry up to 3
    times with a 3-minute wait between attempts if any flow runs are not in a terminal
    state.

    Args:
        deployments: List of deployment dictionaries to run

    Returns:
        List of completed flow runs

    Raises:
        SystemExit: If flows are still not in terminal state after 3 attempts

    """
    max_attempts = 3
    wait_time_seconds = 180

    finished_flow_runs = await create_and_wait_for_flow_run(deployments)

    for attempt in range(max_attempts):
        non_final_runs = [
            flow_run
            for flow_run in finished_flow_runs
            if flow_run.state and not flow_run.state.is_final()
        ]

        if not non_final_runs:
            logger.info("✔ All flow runs are in terminal state.")
            break

        if attempt == max_attempts - 1:
            logger.error(
                "🚨 After %d attempts, %d flow runs still not in terminal state.",
                max_attempts,
                len(non_final_runs),
            )
            sys.exit(1)

        logger.warning(
            "⏰ %d flow runs are not in terminal state."
            " Waiting %d seconds and retrying (attempt %d/%d).",
            len(non_final_runs),
            wait_time_seconds,
            attempt + 1,
            max_attempts,
        )
        await asyncio.sleep(wait_time_seconds)
        finished_flow_runs = await create_and_wait_for_flow_run(deployments)

    return finished_flow_runs


async def run_deployments(
    deployment_filter: str | None = None,
) -> None:
    """Find deployments matching filter criteria and run them concurrently.

    This function finds all deployments that match the provided filter,
    runs them concurrently, and waits for all to complete.

    Args:
        deployment_filter: Optional filter by deployment name

    Returns:
        None. Exits with status code 0 for success or 1 for any failures.

    """
    deployments = await list_deployments(
        deployment_filter_arg=deployment_filter,
    )

    logger.info(
        "Found %s deployments matching the filter '%s'",
        len(deployments),
        deployment_filter,
    )

    if len(deployments) > 0:
        logger.info(
            "Proceeding to run %s deployments concurrently.",
            len(deployments),
        )

        finished_flow_runs = await rerun_until_terminal_state(deployments)

        failures = 0
        for flow_run in finished_flow_runs:
            if flow_run.state and flow_run.state.is_completed():
                logger.info(
                    "Flow run %s completed with state: %s",
                    flow_run.id,
                    flow_run.state,
                )
            else:
                logger.error(
                    "Flow run %s did not complete successfully. Final state: %s",
                    flow_run.id,
                    flow_run.state,
                )
                failures += 1
        if failures > 0:
            logger.error(
                "🚨 %d flow runs did not complete successfully.",
                failures,
            )
            sys.exit(1)

        logger.info("✅ All flow runs completed successfully.")
        sys.exit(0)

    logger.info("No deployments found matching the filter")
    sys.exit(0)


def main() -> None:
    """Parse command line arguments and run Prefect deployments concurrently."""
    parser = argparse.ArgumentParser(
        description="Run Prefect deployments using the Prefect API",
    )
    parser.add_argument("--deployment", help="Filter deployments by name")
    args = parser.parse_args()

    logger.info("Running deployments concurrently")
    asyncio.run(
        run_deployments(
            deployment_filter=args.deployment,
        ),
    )


if __name__ == "__main__":
    main()
