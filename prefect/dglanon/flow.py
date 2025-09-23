"""Prefect flow definition for dbt GDPR anonymization."""
import os
import sys
from collections.abc import Callable  # Added for create_anon_task return type
from pathlib import Path

from dotenv import load_dotenv
from prefect_dbt.cli import DbtCliProfile, DbtCoreOperation
from prefect_dbt.cli.configs import SnowflakeTargetConfigs
from prefect_snowflake.database import SnowflakeConnector

from prefect import flow, get_run_logger, task
from prefect.blocks.system import Secret

# Local imports - Add project root to sys.path
PROJECT_ROOT = Path(__file__).parents[2].absolute()
sys.path.insert(0, str(PROJECT_ROOT / "prefect"))

from dglanon.anonymizer import DglAnonymizer  # noqa: E402
from dglanon.config import DglAnonConfig  # noqa: E402
from dglanon.task import DglAnonTask  # noqa: E402

load_dotenv()


class AnonymizationError(Exception):
    """Custom exception for anonymization failures.

    Raised when one or more anonymization tasks fail during execution.
    This exception is used to signal that the overall anonymization flow
    should be marked as failed in Prefect.
    """


def dgl_anon_config_from_dbt_profile(  # noqa: PLR0913
    dbt_profile: DbtCliProfile,
    sample: bool, # noqa: FBT001
    test_database: str,
    test_schema: str,
    test_warehouse: str,
    test_cancellation_table: str,
) -> DglAnonConfig:
    """Create DglAnonConfig from a DbtCliProfile.

    Args:
        dbt_profile: The dbt CLI profile containing target and connection info.
        test_database:  Database for the test environments (dev, pr, test)
        test_schema:    Schema for the test environments (dev, pr, test)
        test_warehouse: Warehouse for the test environments (dev, pr, test)
        test_cancellation_table: Change the name of the cancellation table
        sample: Sample by left(unified_customer_id, 4) = '1234'

    Returns:
        A DglAnonConfig object configured for the anonymization process.

    """
    return DglAnonConfig(
        environment=dbt_profile.target,
        manifest_file_path=PROJECT_ROOT / "target" / "manifest.json",
        # Accessing private member, consider alternatives if possible
        snfl_connector_block_name=dbt_profile.target_configs.connector._block_document_name,  # noqa: SLF001
        # Sample a subset of the datasets
        # with a limit left(unified_customer_id, 4) = '1234'
        sample = sample,
        test_database=test_database,
        test_schema=test_schema,
        test_warehouse=test_warehouse,
        test_cancellation_table=test_cancellation_table,
    )


@task(name="Install Dbt Packages")
def install_dbt_packages(dbt_profile: DbtCliProfile) -> None:
    """Run dbt deps to install package dependencies."""
    DbtCoreOperation(
        commands=["dbt deps"],
        dbt_cli_profile=dbt_profile,
        overwrite_profiles=True,
    ).run()


@task(name="Compile Dbt Manifest")
def compile_dbt_manifest(dbt_profile: DbtCliProfile) -> None:
    """Run dbt compile to generate the manifest.json file."""
    args = [
        "models/02_dl/message_broker",
        "models/02_dl/asb",
        "models/03_cdw/crm models/04_dm_crm/star",
    ]
    DbtCoreOperation(
        commands=[f"dbt compile -m {' '.join(args)}"],
        dbt_cli_profile=dbt_profile,
        overwrite_profiles=True,
    ).run()


@task(name="Create a Snapshot of Cancellations")
def create_cancellations_snapshot(anon: DglAnonymizer) -> None:
    """Create the cancellation snapshot table using the DglAnonymizer."""
    anon.create_cancellation_snapshot()


def create_anon_task(t: DglAnonTask) -> Callable[..., None]:
    """Dynamically create a Prefect task for a given DglAnonTask.

    Args:
        t: The DglAnonTask containing the SQL queries for anonymization.

    Returns:
        A Prefect task function that can be executed within a flow.

    """

    @task(name=t.name)
    def run_transaction(anon: DglAnonymizer) -> None:
        """Inner task function to run a single anonymization transaction.

        Args:
            anon: The DglAnonymizer instance to use for running the task.

        """
        anon.run_task(t)

    return run_transaction


def get_dbt_credentials(
    dbt_target: str,
    test_database: str,
    test_schema: str,
    test_warehouse: str,
    profile_name: str = "douglas_datahub",
) -> DbtCliProfile:
    """Get Snowflake credentials to execute dbt from Prefect block.

       If you target any of the test environments dev, pr, test, then you should
       supply values for test_database, test_schema, test_warehouse.

    Args:
        test_database:  database
        test_schema:    schema
        test_warehouse: warehouse
        dbt_target: dbt target environment, typically `qa` or `prd`.
        profile_name: dbt profile name. Defaults to `douglas_datahub`.

    Returns:
        CLI profile to execute dbt.

    Raises:
        ValueError: If the provided dbt_target is invalid.

    Logic for selecting the dbt profile:
       1. "dev": Uses 'qa' block (local dev setup assumed).
       2. "pr": Uses 'qa' block, retargets to dev db/schema, limits data (in query).
       3. "test": Uses 'qa' block, retargets to dev db/schema, no data limit.
       4. "qa"/"prd": Uses corresponding 'qa'/'prd' block directly.

       Target env mapping (which dbt profile will be used):
         dev -> dev
         pr -> dev
         test -> dev
         qa -> qa
         prd -> prd

    """
    logger = get_run_logger()

    valid_targets = ["dev", "pr", "test", "qa", "prd"]
    block_env = dbt_target

    if dbt_target not in valid_targets:
        e_msg = f"X `{dbt_target}` is not a valid dbt target."
        raise ValueError(e_msg)

    # Map dev/pr/test targets to the 'qa' block for credential loading
    if dbt_target in ["dev", "pr", "test"]:
        block_env = "qa"

    snowflake_target_configs = SnowflakeTargetConfigs.load(
        f"dbt-prefect-target-config-{block_env}",
    )

    # Retarget pr/test to development database/schema
    if dbt_target in ("dev", "pr", "test"):
        if not all((test_database, test_schema, test_warehouse)):
            err_msg = (
                "You need to provide test_database, test_schema, test_warehouse,"
                " if you use any of the dev, pr, test target environments",
            )
            raise ValueError(err_msg)

        credentials = snowflake_target_configs.connector.credentials
        # If run locally by the developer, try to find their role from
        # the .env file. Otherwise, we assume we run in the PR target
        # in the CI/CD pipeline. When run in the "official" QA/PRD environments,
        # the role from the block will be used directly, with no overrides.
        credentials.role = os.getenv("SNOWFLAKE_ROLE", "S_QA_DBT")
        connector = SnowflakeConnector(
            credentials=credentials,
            database=test_database,
            schema_=test_schema,
            warehouse=test_warehouse,
        )
        # Since we don't construct target configs as intended, set schema manually
        # Accessing private member, consider alternatives if possible
        connector._block_document_name = (  # noqa: SLF001
            snowflake_target_configs.connector._block_document_name  # noqa: SLF001
        )
        snowflake_target_configs = SnowflakeTargetConfigs(connector=connector)
        # Ensure schema attribute exists if needed by subsequent dbt operations
        # Using direct assignment assuming SnowflakeTargetConfigs allows it
        snowflake_target_configs.schema_ = test_schema
        dbt_target = "dev"  # Update target for dbt profile

    dbt_cli_profile = DbtCliProfile(
        name=profile_name,
        target=dbt_target,
        target_configs=snowflake_target_configs,
    )
    logger.info(
        "Got Snowflake credentials from Block %s and created dbt CLI profile.",
        f"dbt-prefect-target-config-{block_env}", # Log block used, not final target
    )
    return dbt_cli_profile


def set_secret_as_env_var(block_name: str) -> None:
    """Set value of secret from Prefect block as environment variable.

    Args:
        block_name: Prefect secret block name.
        env_var_name: Environment variable key name.

    """
    logger = get_run_logger()
    secret = Secret.load(block_name)
    secret_value = secret.get()
    if not secret_value:
        logger.error("Failed to fetch PAT for the scd2 dependency")
    os.environ["DBT_ENV_SECRET_PERSONAL_ACCESS_TOKEN"] = secret_value
    logger.info(
        "Set Prefect secret `%s` as environment variable named %s.",
        block_name,
        "DBT_ENV_SECRET_PERSONAL_ACCESS_TOKEN",
    )


@flow(name="dgl-data-anonymization", log_prints=False)
def dgl_anon_flow(  # noqa: PLR0913
    environment: str,
    test_database: str = "",
    test_schema: str = "",
    test_warehouse: str = "",
    test_cancellation_table: str = "",
    sample: bool | str | None = False, # noqa: FBT001, FBT002
) -> None:
    """Execute the main Prefect flow for the dbt GDPR anonymization process."""
    logger = get_run_logger()
    sample = bool(sample)

    # Set the DBT personal access token from Prefect secret
    set_secret_as_env_var(
        block_name="dbt-env-secret-personal-access-token",
    )

    dbt_profile = get_dbt_credentials(
        dbt_target=environment.lower(),
        test_database=test_database,
        test_schema=test_schema,
        test_warehouse=test_warehouse,
    )
    # Init anonymization objects
    config = dgl_anon_config_from_dbt_profile(
        dbt_profile,
        sample,
        test_database,
        test_schema,
        test_warehouse,
        test_cancellation_table,
    )

    anon = DglAnonymizer(config)
    logger.info("----- Configuration Settings -----")
    logger.info("Environment: %s", config.environment)
    logger.info("Connector Block Name: %s", config.snfl_connector_block_name)
    logger.info(
        "Snowflake Role: %s", dbt_profile.target_configs.connector.credentials.role,
    )
    logger.info("Snowflake Database: %s", dbt_profile.target_configs.connector.database)
    logger.info("Snowflake Schema: %s", dbt_profile.target_configs.connector.schema_)
    logger.info(
        "Snowflake Warehouse: %s", dbt_profile.target_configs.connector.warehouse,
    )
    logger.info("Sample Mode: %s", config.sample)
    logger.info("Test Database: %s", config.test_database)
    logger.info("Test Schema: %s", config.test_schema)
    logger.info("Test Warehouse: %s", config.test_warehouse)
    logger.info("Cancellation Table: %s", config.cancellation_table)
    logger.info("Log Table Name: %s", config.log_table_name)
    logger.info("----------------------------------")

    logger.info("Before we start, we need to install dbt packages and "
                "generate the manifest.json file")

    # 1. Install dbt packages
    install_dbt_packages(dbt_profile)

    # 2. Dbt compile -> manifest.json
    compile_dbt_manifest(dbt_profile)

    # 3. Create a snapshot of all valid cancellations
    create_cancellations_snapshot(anon)

    # 4. Generate and run all anonymization tasks
    task_list = anon.generate_tasks()
    failed_tasks = []
    successful_tasks = []

    if environment == "pr":
        task_list = [t for t in task_list if t.name.endswith("dim_contact")]

    # Sequential execution with error handling (current implementation)
    for t in task_list:
        prefect_task = create_anon_task(t)
        try:
            prefect_task(anon)
            successful_tasks.append(t.name)
            logger.info("✅ Successfully anonymized: %s", str(t.name))
        except Exception as e:
            failed_tasks.append({"task": t.name, "error": str(e)})
            task_error = f"❌ Failed to anonymize {t.name}"
            logger.exception(task_error)

    # VP: If we extend the anonymization to more (larger datasets), we might
    # need to consider running the tasks concurrently to improve performance

    # Report summary
    summary = (
        f"Anonymization complete: {len(successful_tasks)} succeeded, "
        f"{len(failed_tasks)} failed"
    )
    logger.info(summary)

    if successful_tasks:
        logger.info("Successful tables: %s", ", ".join(successful_tasks))

    if failed_tasks:
        logger.error("Failed tables:")
        for failure in failed_tasks:
            logger.error("  - %s: %s", failure["task"], failure["error"])

        # Fail the flow if any tasks failed (standard dbt behavior)
        anon_error = f"Anonymization failed for {len(failed_tasks)} tables"
        raise AnonymizationError(anon_error)


if __name__ == "__main__":
    # In order to run the flow in your development environment, you will have
    # to create the Prefect block named "dbt-prefect-target-config-qa" and put
    # your development database environment configs, along with the role
    # F_DEVELOPER_PI. Make sure it has access to that area and create the
    # log table dgl_anon_log with the corresponding full permissions.
    # In the .env file set a variable DEV_DBT_TARGE=dev to switch automatically
    # to the dev target env on you development machine.
    dgl_anon_flow(
        environment="dev",
        test_database="development",
        test_schema="dbt_vpetkov",
        test_warehouse="development",
        test_cancellation_table="dgl_anon_cancellation_tmp",
        sample=True,
    )
