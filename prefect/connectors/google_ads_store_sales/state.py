"""Flow run state management for Google Ads Store Sales connector.

This module provides a unified FlowRunState class that encapsulates all state
tracking for a single flow run. It handles loading previous cursor values from
Snowflake, mutating state during execution, and persisting state at the end.

Note:
    The state table schema is managed by this module. If the table does not exist,
    it will be created automatically on first save. The table stores a history of
    all flow runs for audit purposes.

Example:
    Using FlowRunState in a flow:

    ```python
    from state import FlowRunState

    # Initialize state (loads previous cursor from Snowflake)
    state = FlowRunState.load_from_snowflake(
        state_config=config.state_config,
        snowflake_connector=connector,
        country_code="DE",
        client_id="1234567890",
        validate_only=False,
    )

    # Mutate state during execution
    state.transactions_fetched = 100
    state.new_cursor = datetime.now(tz=UTC)
    state.uploaded_count = 95
    state.failed_count = 5

    # Mark completed and save
    state.mark_completed("partial_failure")
    state.save_to_snowflake(config.state_config, connector)
    ```

"""

from __future__ import annotations

import logging
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Annotated, Literal

from pydantic import BaseModel, Field

from prefect import runtime

if TYPE_CHECKING:
    from config import StateTrackingConfig
    from prefect_snowflake import SnowflakeConnector

logger = logging.getLogger(__name__)

# Type alias for flow run status
FlowRunStatus = Literal[
    "pending",
    "success",
    "partial_failure",
    "failed",
    "no_data",
    "no_valid_data",
]


class FlowRunState(BaseModel):
    """Unified state tracking for a single flow run.

    This class encapsulates all state-related data for a flow run, providing
    a single source of truth that can be mutated during execution and persisted
    to Snowflake at the end.

    Attributes:
        started_at: Flow run start timestamp (UTC).
        finished_at: Flow run finish timestamp (UTC), set when marked complete.
        previous_cursor: Cursor value from the last successful run (for incremental).
        new_cursor: New cursor value after processing current batch.
        flow_run_name: Prefect flow run name for traceability.
        deployment_version: Prefect deployment version (can change between runs).
        country_code: ISO country code being processed (e.g., DE, FR).
        client_id: Google Ads client ID for this country.
        transactions_fetched: Total rows fetched from Snowflake.
        uploaded_count: Successfully uploaded to Google Ads.
        failed_count: Failed during Google Ads upload.
        invalid_count: Failed validation (skipped before upload).
        job_resource_name: Google Ads offline user data job resource name.
        validate_only: Whether this was a validate-only (dry run) execution.
        status: Current flow run status.

    """

    # Timing
    started_at: datetime = Field(default_factory=lambda: datetime.now(tz=UTC))
    finished_at: Annotated[datetime | None, Field(default=None)]

    # Cursors
    previous_cursor: Annotated[datetime | None, Field(default=None)]
    new_cursor: Annotated[datetime | None, Field(default=None)]

    # Execution context
    flow_run_name: str = Field(default="unknown")
    deployment_version: Annotated[str | None, Field(default=None)]
    country_code: str = Field(...)
    client_id: str = Field(...)

    # Counters
    transactions_fetched: int = Field(default=0)
    uploaded_count: int = Field(default=0)
    failed_count: int = Field(default=0)
    invalid_count: int = Field(default=0)
    total_conversion_value: float = Field(default=0.0)

    # Upload result
    job_resource_name: Annotated[str | None, Field(default=None)]
    validate_only: bool = Field(default=False)

    # Status
    status: FlowRunStatus = Field(default="pending")

    model_config = {"arbitrary_types_allowed": True}

    @classmethod
    def load_from_snowflake(
        cls,
        state_config: StateTrackingConfig | None,
        snowflake_connector: SnowflakeConnector,
        country_code: str,
        client_id: str,
        *,
        validate_only: bool = False,
    ) -> FlowRunState:
        """Load previous cursor value and initialize a new FlowRunState.

        Queries the state table for the most recent successful cursor value
        for the given connector/country, then initializes a new state object
        with that cursor as `previous_cursor`.

        Args:
            state_config: State tracking configuration. If None, state tracking
                is disabled and previous_cursor will be None.
            snowflake_connector: Prefect Snowflake connector block.
            country_code: ISO country code being processed.
            client_id: Google Ads client ID for this country.
            validate_only: Whether this is a validate-only (dry run) execution.

        Returns:
            New FlowRunState instance with previous_cursor populated if found.

        """
        # Capture execution context from Prefect runtime
        flow_run_name = runtime.flow_run.name or "unknown"
        deployment_version = runtime.deployment.version

        previous_cursor: datetime | None = None

        if state_config is not None:
            connector_name = f"google_ads_store_sales_{country_code}"
            query = cls._get_read_query(state_config, connector_name)

            try:
                result = snowflake_connector.fetch_one(query)
                if result:
                    previous_cursor = result[0]
                    logger.info("Loaded previous cursor: %s", previous_cursor)
            except Exception as error:  # noqa: BLE001
                logger.warning(
                    "No previous state found for %s: %s",
                    connector_name,
                    error,
                    exc_info=True,
                )
        else:
            logger.warning("State tracking disabled")

        return cls(
            flow_run_name=flow_run_name,
            deployment_version=deployment_version,
            country_code=country_code,
            client_id=client_id,
            previous_cursor=previous_cursor,
            validate_only=validate_only,
        )

    def save_to_snowflake(
        self,
        state_config: StateTrackingConfig | None,
        snowflake_connector: SnowflakeConnector,
    ) -> None:
        """Persist current state to Snowflake.

        Inserts a new row into the state table with the current state values.
        Creates the table if it doesn't exist on first run.

        Note:
            This method does NOT save state if:
            - state_config is None (state tracking disabled)
            - validate_only is True (dry run should not advance cursor)

        Args:
            state_config: State tracking configuration. If None, save is skipped.
            snowflake_connector: Prefect Snowflake connector block.

        """
        if state_config is None:
            logger.warning("State tracking disabled, skipping state save")
            return

        if self.validate_only:
            logger.info("Validate-only run, skipping state save")
            return

        connector_name = f"google_ads_store_sales_{self.country_code}"
        query = self._get_write_query(state_config, connector_name)

        try:
            snowflake_connector.execute(query)
            logger.info("Saved state with cursor: %s", self.new_cursor)
        except Exception as e:
            error_msg = str(e)
            if "does not exist" in error_msg or "not authorized" in error_msg:
                logger.warning(
                    "State table does not exist. Creating: %s.%s.%s",
                    state_config.database,
                    state_config.schema_name,
                    state_config.table_name,
                )

                # Create the table
                create_query = self._get_create_table_query(state_config)
                snowflake_connector.execute(create_query)
                logger.info("Successfully created state table")

                # Retry the insert
                snowflake_connector.execute(query)
                logger.info("Saved state with cursor: %s", self.new_cursor)
            else:
                raise

    def mark_completed(self, status: FlowRunStatus) -> None:
        """Mark the flow run as completed with the given status.

        Sets `finished_at` to the current UTC time and updates the status.

        Args:
            status: Final status of the flow run.

        """
        self.finished_at = datetime.now(tz=UTC)
        self.status = status

    def to_artifact_description(self) -> str:
        """Generate markdown description for Prefect artifact.

        Returns:
            Markdown-formatted string summarizing the flow run.

        """
        total_failed = self.failed_count + self.invalid_count

        previous_str = (
            self.previous_cursor.isoformat()
            if self.previous_cursor
            else "N/A (initial load)"
        )
        new_str = self.new_cursor.isoformat() if self.new_cursor else "N/A"
        finished_str = (
            self.finished_at.isoformat() if self.finished_at else "In progress"
        )

        return f"""
# 📊 Google Ads Store Sales Upload Summary

**Country:** {self.country_code}
**Client ID:** {self.client_id}
**Flow Run:** {self.flow_run_name}
**Deployment Version:** {self.deployment_version or "N/A"}

**Time Range:**
- Started: {self.started_at.isoformat()}
- Finished: {finished_str}

**Cursor:**
- Previous: {previous_str}
- New: {new_str}

**Totals:**
- Transactions Fetched: {self.transactions_fetched}
- Successfully Uploaded: {self.uploaded_count}
- Failed (upload): {self.failed_count}
- Invalid (skipped): {self.invalid_count}
- Total Failed: {total_failed}
- Total Conversion Value: {self.total_conversion_value}

**Google Ads Job:** {self.job_resource_name or "N/A"}
**Validate Only:** {self.validate_only}
**Status:** {self.status}
        """

    def to_result_dict(self) -> dict:
        """Generate flow return value dictionary.

        Returns:
            Dictionary suitable for flow return value.

        """
        return {
            "status": self.status,
            "country_code": self.country_code,
            "client_id": self.client_id,
            "transactions_fetched": self.transactions_fetched,
            "uploaded_count": self.uploaded_count,
            "failed_count": self.failed_count,
            "invalid_count": self.invalid_count,
            "total_conversion_value": self.total_conversion_value,
            "job_resource_name": self.job_resource_name,
            "validate_only": self.validate_only,
        }

    @staticmethod
    def _get_read_query(config: StateTrackingConfig, connector_name: str) -> str:
        """Generate SQL query to read last cursor value.

        Args:
            config: State tracking configuration.
            connector_name: Unique connector identifier.

        Returns:
            SQL query string.

        """
        return f"""
            SELECT new_cursor
            FROM {config.database}.{config.schema_name}.{config.table_name}
            WHERE connector_name = '{connector_name}'
              AND status IN ('success', 'partial_failure')
            ORDER BY finished_at DESC
            LIMIT 1
        """  # noqa: S608

    def _get_write_query(
        self,
        config: StateTrackingConfig,
        connector_name: str,
    ) -> str:
        """Generate SQL query to write state record.

        Args:
            config: State tracking configuration.
            connector_name: Unique connector identifier.

        Returns:
            SQL INSERT query string.

        """
        previous_cursor_str = (
            f"'{self.previous_cursor.isoformat()}'" if self.previous_cursor else "NULL"
        )
        new_cursor_str = (
            f"'{self.new_cursor.isoformat()}'" if self.new_cursor else "NULL"
        )
        finished_at_str = (
            f"'{self.finished_at.isoformat()}'" if self.finished_at else "NULL"
        )
        deployment_version_str = (
            f"'{self.deployment_version}'" if self.deployment_version else "NULL"
        )
        job_resource_name_str = (
            f"'{self.job_resource_name}'" if self.job_resource_name else "NULL"
        )

        return f"""
            INSERT INTO {config.database}.{config.schema_name}.{config.table_name}
            (
                connector_name,
                flow_run_name,
                deployment_version,
                country_code,
                client_id,
                previous_cursor,
                new_cursor,
                started_at,
                finished_at,
                transactions_fetched,
                uploaded_count,
                failed_count,
                invalid_count,
                job_resource_name,
                status
            )
            SELECT
                '{connector_name}',
                '{self.flow_run_name}',
                {deployment_version_str},
                '{self.country_code}',
                '{self.client_id}',
                {previous_cursor_str},
                {new_cursor_str},
                '{self.started_at.isoformat()}',
                {finished_at_str},
                {self.transactions_fetched},
                {self.uploaded_count},
                {self.failed_count},
                {self.invalid_count},
                {job_resource_name_str},
                '{self.status}'
        """

    @staticmethod
    def _get_create_table_query(config: StateTrackingConfig) -> str:
        """Generate SQL query to create state tracking table.

        Args:
            config: State tracking configuration.

        Returns:
            SQL CREATE TABLE query string.

        """
        full_table = f"{config.database}.{config.schema_name}.{config.table_name}"
        return f"""
            CREATE TABLE IF NOT EXISTS {full_table} (
                connector_name VARCHAR(255) NOT NULL,
                flow_run_name VARCHAR(500) NOT NULL,
                deployment_version VARCHAR(100),
                country_code VARCHAR(10) NOT NULL,
                client_id VARCHAR(50) NOT NULL,
                previous_cursor TIMESTAMP_TZ,
                new_cursor TIMESTAMP_TZ,
                started_at TIMESTAMP_TZ NOT NULL,
                finished_at TIMESTAMP_TZ,
                transactions_fetched INTEGER NOT NULL DEFAULT 0,
                uploaded_count INTEGER NOT NULL DEFAULT 0,
                failed_count INTEGER NOT NULL DEFAULT 0,
                invalid_count INTEGER NOT NULL DEFAULT 0,
                job_resource_name VARCHAR(500),
                status VARCHAR(50) NOT NULL,
                created_at TIMESTAMP_TZ DEFAULT CURRENT_TIMESTAMP()
            )
        """
