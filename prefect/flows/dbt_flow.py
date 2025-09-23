"""Main flow to run dbt commands in Prefect."""

import os
import re
import zipfile
from pathlib import Path
from typing import Literal

from azure.identity import ManagedIdentityCredential
from azure.storage.blob import BlobClient, BlobServiceClient
from prefect_dbt.cli import DbtCliProfile, DbtCoreOperation
from prefect_dbt.cli.configs import SnowflakeTargetConfigs
from slack_sdk.webhook import WebhookClient

from prefect import flow, get_run_logger, task
from prefect.artifacts import create_markdown_artifact
from prefect.blocks.system import Secret
from prefect.context import FlowRunContext


class DbtExecutionError(Exception):
    """Custom exception for execution failures in `dbt` commands."""

    def __init__(
        self,
        dbt_cmd: list[str],
        dbt_target: Literal["qa", "prd"],
    ) -> None:
        """Initialize the exception with a message."""
        super().__init__(
            f"❌ Flow experienced errors in execution dbt command `{dbt_cmd}` "
            f"and for target `{dbt_target}`.",
        )


class NoValidDbtTargetError(Exception):
    """Custom exception if `dbt` target is not valid."""

    def __init__(
        self,
        dbt_target: Literal["qa", "prd"],
    ) -> None:
        """Initialize the exception with a message."""
        super().__init__(f"❌ `{dbt_target}` is not a valid dbt target.")


class NoValidMarkdownTargetError(Exception):
    """Custom exception if the target for markdown links is not valid."""

    def __init__(
        self,
        target_asset: str,
    ) -> None:
        """Initialize the exception with a message."""
        super().__init__(
            f"❌  {target_asset} is not a valid target to create markdown links.",
        )


@flow(log_prints=False)
def dbt_flow(
    dbt_cmd: list[str],
    dbt_target: Literal["qa", "prd"],
    job_artifact_dirs: list[str],
    slack_channel: Literal["test", "prd", "adtriba"] | None = None,
    user_ids: list[str] | None = None,
) -> None:
    """Prefect flow to run regular dbt commands and execute Elementary afterwards.

    If the dbt invocation fails a Slack notifications will be sent to a defined channel.

    Args:
        dbt_cmd (List[str]): dbt command(s) to execute.
        dbt_target (Literal["qa", "prd"]): dbt target environment, typically `qa` or
            `prd`.
        job_artifact_dirs (List[str]): Directories uploaded zipped to Azure Blob
            Storage.
        user_ids (List[str]): List with users who are responsible for/own the
            deployment.
        slack_channel (Optional[Literal["test", "prd"]]): Slack notification channel,
            either `prd`, `test` or `adtriba`. Defaults to `None` to disable
            notifications.

    Raises:
        Exception: Raised when dbt invocation is not successful.

    """
    set_secret_as_env_var(
        secret_name="azure-devops-pat",  # noqa: S106
        env_var_name="DBT_ENV_SECRET_PERSONAL_ACCESS_TOKEN",
    )

    dbt_profile = get_dbt_credentials(dbt_target)
    dbt_status, dbt_logs = run_dbt_operation(dbt_cmd, dbt_profile)
    blob_urls = upload_job_artifacts(job_artifact_dirs)

    create_prefect_artifact(dbt_logs, blob_urls)

    if not dbt_status:
        notify_slack(
            slack_channel,
            dbt_cmd,
            dbt_target,
            blob_urls,
            user_ids,
            is_dbt_operation_successful=dbt_status,
        )
        raise DbtExecutionError(dbt_cmd, dbt_target)


@task(name="💻 Run dbt operation")
def run_dbt_operation(
    dbt_cmd: list[str],
    dbt_profile: DbtCliProfile,
) -> tuple[bool, list[str]]:
    """Execute the entered dbt command(s).

    Args:
        dbt_cmd (List[str]): dbt command(s) to execute.
        dbt_profile (DbtCliProfile): CLI profile to execute dbt.

    Raises:
        Exception: Raised when dbt invocation was not successful.

    Returns:
        List[str]: The lines output from the shell command as a list.
        bool: Execution status of dbt operation, either success (`True`) or
            failure (`False`)

    """
    logger = get_run_logger()
    try:
        logger.info("Try to execute dbt commands: %s.", dbt_cmd)
        dbt_logs = DbtCoreOperation(
            commands=dbt_cmd,
            dbt_cli_profile=dbt_profile,
            overwrite_profiles=True,
        ).run()
    except RuntimeError as e:
        error_msg = f"❌ dbt command could not be executed successfully. [Error: {e}]"
        dbt_logs = [error_msg]
        logger.exception(error_msg)
        return False, [error_msg]
    else:
        logger.info("Execution of dbt commands was successful.")
        return True, dbt_logs


def get_dbt_credentials(
    dbt_target: Literal["qa", "prd"],
    profile_name: str = "douglas_datahub",
) -> DbtCliProfile:
    """Get Snowflake credentials to execute dbt from Prefect block.

    Args:
        dbt_target (str): dbt target environment, typically `qa` or `prd`.
        profile_name (str, optional): dbt profile name. Defaults to `douglas_datahub`.

    Returns:
        DbtCliProfile: CLI profile to execute dbt.

    """
    logger = get_run_logger()

    if dbt_target in ["qa", "prd"]:
        snowflake_target_configs = SnowflakeTargetConfigs.load(
            f"dbt-prefect-target-config-{dbt_target}",
        )
    else:
        raise NoValidDbtTargetError(dbt_target)

    dbt_cli_profile = DbtCliProfile(
        name=profile_name,
        target=dbt_target,
        target_configs=snowflake_target_configs,
    )

    logger.info(
        "Got Snowflake credentials from Block `dbt-prefect-target-config-%s` and "
        "created dbt CLI profile.",
        dbt_target,
    )

    return dbt_cli_profile


def set_secret_as_env_var(secret_name: str, env_var_name: str) -> None:
    """Set value of secret from Prefect block as environment variable.

    Args:
        secret_name (str): Prefect secret block name.
        env_var_name (str): Environment variable key name.

    """
    logger = get_run_logger()
    secret = Secret.load(secret_name)
    os.environ[env_var_name] = secret.get()
    logger.info(
        "Set Prefect secret `%s` as environment variable named %s.",
        secret_name,
        env_var_name,
    )


@task(name="⤴️ Upload job artifacts to ADLS")
def upload_job_artifacts(folders_to_zip: list[str]) -> dict[str, BlobClient] | None:
    """Upload job artifacts as Zip files to Azure Blob Storage.

    Args:
        folders_to_zip (List[str]): Folders to upload as zipped files.

    Returns:
        Optional[List[str]]: URLs of uploaded blobs.

    """
    logger = get_run_logger()
    credentials = authenticate_to_azure()

    if credentials:
        blob_clients = {}
        for source_folder in folders_to_zip:
            zip_file = zip_folder(source_folder)
            blob_client = upload_blob_to_adls(zip_file, credentials)
            blob_clients[zip_file] = blob_client
        return blob_clients
    return logger.warning(
        "Flow runs on your local machine. Job artifacts won't be uploaded.",
    )


def authenticate_to_azure(
    prefect_api_url: str = "http://10.0.1.4:4200/api",
) -> ManagedIdentityCredential | None:
    """Authenticate to Microsoft Azure using Azure Python SDK.

    When running on the Azure Virtual Machine hosting Prefect this function uses a
    system assigned Managed Identity.

    Identifiying the Azure VM by using the PREFECT_API_URL environment variable might be
    not the best way, but it should work (for now).

    Args:
        prefect_api_url (str): Hostname of Azure VM hosting Prefect instance.

    Returns:
        ManagedIdentityCredential:code  Azure login credentials.

    """
    logger = get_run_logger()
    logger.info(
        "Authenticating to host running Prefect on '%s'.",
        os.environ.get("PREFECT_API_URL"),
    )

    if os.environ.get("PREFECT_API_URL") == prefect_api_url:
        logger.info(
            "Flow runs on %s. Getting system-assigned Managed Identity.",
            prefect_api_url,
        )
        return ManagedIdentityCredential()
    return logger.warning(
        "Flow runs on your local machine. No credentials will be fetched.",
    )


def upload_blob_to_adls(
    filepath_to_upload: str,
    credentials: ManagedIdentityCredential,
    account_name: str = "datahubdbtartefacts",
    container_name: str = "prefect-flow-dbt-artefacts",
) -> BlobClient:
    """Upload file as blob to ADLS Gen2 container.

    Args:
        filepath_to_upload (str): Path to file.
        credentials (ManagedIdentityCredential): Azure login credentials.
        account_name (str): ADLS account name.
            Defaults to "datahubdbtartefacts".
        container_name (str, optional): ADLS container name.
            Defaults to "prefect-flow-dbt-artefacts".

    Returns:
        str: URL of uploaded blob.

    """
    logger = get_run_logger()
    logger.info("Starting to upload file %s to ADLS.", filepath_to_upload)

    blob_service_client = BlobServiceClient(
        account_url=f"https://{account_name}.blob.core.windows.net",
        credential=credentials,
    )

    container_client = blob_service_client.get_container_client(container_name)
    target_filename = create_filename_from_run_context(filepath_to_upload)

    with Path(filepath_to_upload).open(mode="rb") as data:
        blob_client = container_client.upload_blob(
            name=target_filename,
            data=data,
            overwrite=True,
        )
    logger.info("File %s uploaded to ADLS as %s.", filepath_to_upload, target_filename)

    return blob_client


def create_filename_from_run_context(
    filepath_to_upload: str,
    file_extension: str = "zip",
) -> str:
    """Create filename from Prefect runtime context.

    Args:
        filepath_to_upload (str): Path to file.
        file_extension (str, optional): File extension. Defaults to "zip".

    Returns:
        str: Recognizable filename for blob.

    """
    logger = get_run_logger()
    run_context = FlowRunContext.get()

    flow_id = run_context.flow_run.id
    flow_name = run_context.flow.name
    flow_run_name = run_context.flow_run.name
    start_time = run_context.flow_run.start_time.strftime("%y%m%d_%H%M%S")

    filename_with_extension = Path(filepath_to_upload).name
    filename_without_extension = Path(filename_with_extension).stem
    target_filename = (
        f"{start_time}__{flow_name}__{flow_run_name}__"
        f"{filename_without_extension}__{flow_id.hex}.{file_extension}"
    )

    logger.debug("Filename: %s", target_filename)

    return target_filename


def zip_folder(folder_path: str) -> str:
    """Zip a folder and its contents.

    Args:
        folder_path (str): Path to the folder to be zipped.

    Returns:
        zip_path (str): Path to the output zip file.

    """
    logger = get_run_logger()

    if not Path(folder_path).exists():
        logger.error("Folder '%s' does not exist.", folder_path)

    zip_path = f"./{folder_path}.zip"

    with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as zip_file:
        # Walk through the directory and add files to the zip file
        for root, _dirs, files in os.walk(folder_path):
            for file in files:
                file_path = Path(root) / file
                rel_path = os.path.relpath(file_path, folder_path)
                zip_file.write(file_path, rel_path)

    logger.info("Zipped folder '%s' to file path '%s'.", folder_path, zip_path)

    return zip_path


@task(name="📦 Create Prefect artifact")
def create_prefect_artifact(
    dbt_logs: list[str],
    blob_clients: dict[str, BlobClient] | None,
) -> None:
    """Create Prefect artifact containing relevant information about `dbt` invocation.

    Args:
        dbt_logs (List[str]): The lines output from the `dbt` command as a list.
        blob_clients (Optional[Dict[str, BlobClient]): The BlobClient of uploaded flow
            run artifact.

    """
    logger = get_run_logger()
    run_context = FlowRunContext.get()

    flow_id = run_context.flow_run.id
    flow_name = run_context.flow.name
    flow_run_name = run_context.flow_run.name
    start_time = run_context.flow_run.start_time.strftime("%Y %b %d, %H:%M:%S UTC")

    cleaned_strings = remove_asci_escape_code_sequences(dbt_logs)
    markdown_logs = "<br>".join(cleaned_strings)

    markdown_links = create_markdown_for_adls_links(blob_clients, "prefect_artifact")

    markdown = f"""# 🏃‍♂️‍➡️ dbt Run Report ({flow_name})

## Details

🆔 Flow UUID: **{flow_id}**
⏰ Flow Started: **{start_time}**
🌊 Flow Run Name: **{flow_run_name}**

---

## Links
{markdown_links}

---

## Logs

<details>
    <summary>Click to expand <b>dbt logs</b></summary>
    <pre>
        <code>
{markdown_logs}
        </code>
    </pre>
</details>

"""

    prefect_artifact_uuid = create_markdown_artifact(
        key=flow_name,
        markdown=markdown,
        description=f"dbt Logs for {flow_name}",
    )

    logger.info(
        "Created Prefect artifact for `%s` with UUID %s.",
        flow_run_name,
        prefect_artifact_uuid,
    )


def create_markdown_for_adls_links(
    blob_clients: dict[str, BlobClient] | None,
    target_asset: str,
    subscription: str = "b5193c2f-c12e-47d5-94a1-eb5596d05325",
    resource_group: str = "rg-Infrastructure-AKS-Data",
) -> str:
    """Create a markdown link list for run artifacts in Azure Data Lake Storage Gen2.

    Args:
        blob_clients (Optional[Dict[str, BlobClient]]): The BlobClient of uploaded flow
            run artifact.
        target_asset (str): Target for markdown list, either `prefect_artifact` or
            `slack_notification`.
        subscription (str): Azure subscription ID.
        resource_group (str): Azure resource group name.

    Raises:
        Exception: Raised when `target_asset` is not `prefect_artifact` or
            `slack_notification`

    Returns:
        str: Links to ADLS uploads as markdown string.

    """
    if blob_clients:
        markdown_link_list = []

        for zip_path, blob_client in blob_clients.items():
            if target_asset in {"prefect_artifact", "slack_notification"}:
                markdown_link = (
                    f"*{zip_path}* as blob on "
                    f"<https://portal.azure.com/#view/Microsoft_Azure_Storage/"
                    f"BlobPropertiesBladeV2/storageAccountId/"
                    f"%2Fsubscriptions%2F{subscription}%2FresourceGroups%2F{resource_group}"
                    f"%2Fproviders%2FMicrosoft.Storage%2FstorageAccounts%2F"
                    f"{blob_client.account_name}/path/{blob_client.container_name}"
                    f"%2F{blob_client.blob_name}/isDeleted~/false/tabToload~/0|"
                    f"Azure Data Lake Gen2>"
                )
                markdown_link_list.append(markdown_link)
            else:
                raise NoValidMarkdownTargetError(target_asset)

        if len(markdown_link_list) > 1:
            if target_asset == "prefect_artifact":
                markdown_links = "\n    ".join(markdown_link_list)
            elif target_asset == "slack_notification":
                markdown_links = "\n".join(markdown_link_list)
            else:
                raise NoValidMarkdownTargetError(target_asset)
        else:
            markdown_links = markdown_link_list[0]
    else:
        markdown_links = "No links available."

    return markdown_links


def remove_asci_escape_code_sequences(list_of_strings: list[str]) -> list[str]:
    """Remove ASCI escape code sequences from a list of strings.

    Args:
        list_of_strings (List[str]): List of strings with ASCI escape code sequences.

    Returns:
        List[str]: Cleaned list of strings without ASCI escape code sequences.

    """
    asci_escape_code_pattern = r"\x1b\[([0-9]{1,2}(;[0-9]{1,2})*)?[m|K]"
    ansi_escape = re.compile(asci_escape_code_pattern)
    return [ansi_escape.sub("", string) for string in list_of_strings]


@task(name="🛎️ Send Slack notification")
def notify_slack(  # noqa: PLR0913
    slack_channel: Literal["test", "prd", "adtriba"] | None,
    dbt_cmd: list[str],
    dbt_target: str,
    blob_clients: dict[str, BlobClient] | None,
    user_ids: list[str] | None,
    prefect_azure_vm_url: str = "20.8.105.126",
    *,
    is_dbt_operation_successful: bool,
) -> None:
    """Send notification about `dbt` invocation within Prefect flow to Slack channel.

    Args:
        slack_channel (Optional[str]): Slack notification channel, either `prd`,
            `test` or `adtriba`. Defaults to `None` to disable notifications.
        is_dbt_operation_successful (bool): Execution status of dbt operation, either
            success (`True`) or failure (`False`)
        dbt_cmd (List[str]): dbt command(s) to execute.
        dbt_target (str): dbt target environment, typically `qa` or `prd`.
        blob_clients (Optional[Dict[str, BlobClient]]): The BlobClient of uploaded
            flow run artifact.
        user_ids (Optional[List[str]]): This user_ids which should be taged in
            the slack message if an error occurs
        prefect_azure_vm_url (str): The IP address or hostname of the Azure VM running
            Prefect, used to construct URLs in notifications.

    """
    logger = get_run_logger()

    if slack_channel:
        logger.info(
            "Slack channel is set to `%s`. Notifications active.",
            slack_channel,
        )
        run_context = FlowRunContext.get()

        markdown_links = create_markdown_for_adls_links(
            blob_clients,
            "slack_notification",
        )

        prefect_host = run_context.client.api_url.host
        if prefect_host == "10.0.1.4":
            prefect_host = prefect_azure_vm_url

        if user_ids is None:
            notification_user_id = []
        else:
            notification_user_id = ", ".join(f"<@{user_id}>" for user_id in user_ids)

        slack_notification_block = [
            {
                "type": "header",
                "text": {
                    "type": "plain_text",
                    "text": ":sparkles: dbt Run Report",
                    "emoji": True,
                },
            },
            {
                "type": "actions",
                "block_id": "actions1",
                "elements": [
                    {
                        "type": "button",
                        "text": {
                            "type": "plain_text",
                            "text": "❌ FAILED"
                            if not is_dbt_operation_successful
                            else "✅ SUCCESS",
                            "emoji": True,
                        },
                        "style": "danger"
                        if not is_dbt_operation_successful
                        else "primary",
                        "value": "click_me_123",
                        "url": f"http://{prefect_host}:{run_context.client.api_url.port}/flow-runs/flow-run/{run_context.flow_run.id.hex}",
                        "action_id": "button-action",
                    },
                ],
            },
            {
                "type": "header",
                "text": {
                    "type": "plain_text",
                    "text": "Flow Details",
                    "emoji": True,
                },
            },
            {
                "type": "section",
                "fields": [
                    {
                        "type": "mrkdwn",
                        "text": f":id: *Flow ID:*\n{run_context.flow_run.id}",
                    },
                    {
                        "type": "mrkdwn",
                        "text": f":eyes: *Flow Name:*\n<http://{prefect_host}:{run_context.client.api_url.port}/flows/flow/{run_context.flow_run.flow_id.hex}|{run_context.flow.name}>",
                    },
                ],
            },
            {
                "type": "section",
                "fields": [
                    {
                        "type": "mrkdwn",
                        "text": (
                            f":alarm_clock: *Started at:*\n"
                            f"{run_context.flow_run.start_time.strftime('%Y %b %d, %H:%M:%S UTC')}"  # noqa: E501
                        ),
                    },
                    {
                        "type": "mrkdwn",
                        "text": f":round_pushpin: *Flow Run Name:*\n<http://{prefect_host}:{run_context.client.api_url.port}/flow-runs/flow-run/{run_context.flow_run.id.hex}|{run_context.flow_run.name}>",
                    },
                ],
            },
            {"type": "divider"},
            {
                "type": "header",
                "text": {
                    "type": "plain_text",
                    "text": "dbt Run Details",
                    "emoji": True,
                },
            },
            {
                "type": "section",
                "fields": [
                    {
                        "type": "mrkdwn",
                        "text": f":earth_africa: *Environment:*\n{dbt_target}",
                    },
                    {
                        "type": "mrkdwn",
                        "text": ":mag: *Status:*\n❌ FAILED"
                        if not is_dbt_operation_successful
                        else ":mag: *Status:*\n✅ SUCCESS",
                    },
                ],
            },
            {
                "type": "section",
                "fields": [
                    {
                        "type": "mrkdwn",
                        "text": f":computer: *dbt command:*\n```{dbt_cmd}```",
                    },
                ],
            },
            {
                "type": "section",
                "fields": [
                    {
                        "type": "mrkdwn",
                        "text": (
                            f":bust_in_silhouette: *Responsible Users*\n "
                            f"{notification_user_id}"
                        ),
                    },
                ],
            },
            {"type": "divider"},
            {
                "type": "header",
                "text": {
                    "type": "plain_text",
                    "text": "Links to ADLS blobs",
                    "emoji": True,
                },
            },
            {
                "type": "section",
                "text": {
                    "type": "mrkdwn",
                    "text": f"{markdown_links}",
                },
            },
            {"type": "divider"},
            {
                "type": "section",
                "text": {"type": "mrkdwn", "text": " "},
                "accessory": {
                    "type": "button",
                    "text": {
                        "type": "plain_text",
                        "text": "↖️  Go to Prefect Flow",
                        "emoji": True,
                    },
                    "value": "click_me_123",
                    "url": f"http://{prefect_host}:{run_context.client.api_url.port}/flow-runs/flow-run/{run_context.flow_run.id.hex}",
                    "action_id": "button-action",
                },
            },
            {
                "type": "section",
                "text": {"type": "mrkdwn", "text": " "},
                "accessory": {
                    "type": "button",
                    "text": {
                        "type": "plain_text",
                        "text": "↖️  Go to Prefect Deployment",
                        "emoji": True,
                    },
                    "value": "click_me_123",
                    "url": f"http://{prefect_host}:{run_context.client.api_url.port}/deployments/deployment/{run_context.flow_run.deployment_id.hex}?tab=Runs",
                    "action_id": "button-action",
                },
            },
        ]

        slack_webhook_url = Secret.load(f"slack-webhook-{slack_channel}")
        slack_webhook_client = WebhookClient(slack_webhook_url.get())

        response = slack_webhook_client.send(
            text=f"🛎️ Prefect notification ({slack_channel})",
            blocks=slack_notification_block,
        )
        logger.info(
            "Slack Webhook response is '%s' (%s)",
            response.body,
            response.status_code,
        )

    else:
        logger.info(
            "Slack channel is set to `%s`. Won't send notifications.",
            slack_channel,
        )
