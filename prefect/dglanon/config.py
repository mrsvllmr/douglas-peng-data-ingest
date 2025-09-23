"""Configuration data class for dbt GDPR anonymization."""
from dataclasses import dataclass
from pathlib import Path
from typing import ClassVar


@dataclass(frozen=True)
class DglAnonConfig:
    """Configuration settings for the DGL anonymization process.

    This dataclass holds all configuration needed for the anonymization workflow,
    including environment settings, database connection details, and file paths.

    Attributes:
        environment: Target environment (dev, qa, prd) for anonymization.
        cancellation_table_core: Core cancellation table used for anonymization logic.
        cancellation_fields: List of field names related to cancellation data.
        manifest_file_path: Path to the dbt manifest.json file.
        snfl_connector_block_name: Name of the Prefect Snowflake connector block.

    """

    # Environment configuration
    environment: str

    # Core cancellation table that is used for anonymization
    cancellation_table_core = "cdw_prd.crm.cdw_crm__dim_cancellation"

    # Fields related to cancellation data that are used across queries
    cancellation_fields: ClassVar[list[str]] = [
        "_cancellation_sk",
        "_customer_sk",
        "country_cd",
        "unified_customer_id",
        "_cancellation_version_start",
    ]

    # Dbt configuration
    manifest_file_path: Path
    snfl_connector_block_name: str
    sample: bool = False

    test_database: str = ""
    test_schema: str = ""
    test_warehouse: str = ""
    test_cancellation_table: str = ""

    # We can consider loading these from the deployment config as well
    @property
    def cancellation_table(self) -> str:
        """Get the environment-specific cancellation snapshot table name.

        Returns:
            Fully qualified table name for the cancellation snapshot table
            based on the current environment (prd, qa, or dev).

        """
        env_mapping = {
            "prd": "maintenance_prd.anonymization.dgl_anon_cancellation",
            "qa": "maintenance_qa.anonymization.dgl_anon_cancellation",
        }
        # If we run in one of the test environments (dev, pr, test), then we
        # need to figure out where our table should be located. Due to some
        # permission errors etc, we might also want to change where the
        # cancellation table is located:
        table = self.test_cancellation_table
        if not table:
            table = "dgl_anon_cancellation"
        return env_mapping.get(
            self.environment,
            # default fallback
            f"{self.test_database}.{self.test_schema}.{table}",

        )

    @property
    def log_table_name(self) -> str:
        """Get the environment-specific anonymization log table name.

        Returns:
            Fully qualified table name for the anonymization log table
            based on the current environment (prd, qa, or dev).

        """
        env_mapping = {
            "prd": "maintenance_prd.anonymization.dgl_anon_log",
            "qa": "maintenance_qa.anonymization.dgl_anon_log",
            # If we run in one of the test environments (dev, pr, test), then we
            # need to figure out where our table should be located:
        }
        return env_mapping.get(
            self.environment,
            # default fallback
            f"{self.test_database}.{self.test_schema}.dgl_anon_log",
        )

    @property
    def sampling_filter(self) -> str:
        """Get sampling filter for PR/CI environments.

        Uses deterministic prefix matching on unified_customer_id to ensure:
        - Consistent subset across all tables (same customers everywhere)
        - Successful joins between tables
        - Reproducible test results
        - Fast CI/CD pipeline execution

        Returns:
            SQL WHERE clause fragment for filtering, or empty string if no filtering.

        """
        if self.sample:
            # This gives us real data but small enough for fast CI/CD
            return "and left(unified_customer_id, 4) = '1234'"
        return ""
