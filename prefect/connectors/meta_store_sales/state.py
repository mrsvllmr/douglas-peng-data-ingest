"""State management module for Meta Store Sales connector.

This module provides classes for:
- RunMetrics: Track connector run metrics (events processed, sent, API calls, batches)
- ConnectorState: Represent current state (country, cursor timestamp)
- StateManager: Persist state in Snowflake (load/save cursor, manage metrics)

State is stored per country in Snowflake with append-only schema:
- country (VARCHAR): Country code
- cursor_timestamp (TIMESTAMP_NTZ): Last processed timestamp
- inserted_at (TIMESTAMP_NTZ): When this record was inserted

Multiple records can exist per country for historical tracking.
When loading state, the latest record (by inserted_at) is returned.
"""

from __future__ import annotations

from datetime import datetime  # noqa: TC003
from typing import TYPE_CHECKING

from prefect_snowflake import SnowflakeConnector

if TYPE_CHECKING:
    from config import SnowflakeStateConfig


class RunMetrics:
    """Tracks metrics for a single connector run.

    Attributes:
        events_processed: Number of events extracted from Snowflake.
        invalid_events: Number of events that failed validation.
        events_sent: Number of events successfully sent to Meta API.
        api_calls_made: Number of API calls made to Meta.
        batches_processed: Number of batches processed.

    """

    def __init__(self) -> None:
        """Initialize metrics with zero values."""
        self.events_processed: int = 0
        self.invalid_events: int = 0
        self.events_sent: int = 0
        self.api_calls_made: int = 0
        self.batches_processed: int = 0

    def increment_events_processed(self, count: int) -> None:
        """Increment events processed counter.

        Args:
            count: Number of events to add.

        """
        self.events_processed += count

    def increment_invalid_events(self, count: int = 1) -> None:
        """Increment invalid events counter.

        Args:
            count: Number of invalid events to add.

        """
        self.invalid_events += count

    def increment_events_sent(self, count: int) -> None:
        """Increment events sent counter.

        Args:
            count: Number of events to add.

        """
        self.events_sent += count

    def increment_api_calls(self, count: int = 1) -> None:
        """Increment API calls counter.

        Args:
            count: Number of API calls to add.

        """
        self.api_calls_made += count

    def increment_batches(self, count: int = 1) -> None:
        """Increment batches processed counter.

        Args:
            count: Number of batches to add.

        """
        self.batches_processed += count

    def to_dict(self) -> dict[str, int]:
        """Convert metrics to dictionary for Prefect artifacts.

        Returns:
            Dictionary with metric names and values.

        """
        return {
            "events_processed": self.events_processed,
            "invalid_events": self.invalid_events,
            "events_sent": self.events_sent,
            "api_calls_made": self.api_calls_made,
            "batches_processed": self.batches_processed,
        }


class ConnectorState:
    """Represents the current state of the connector.

    Attributes:
        country: Country code (e.g., DE, FR, NL).
        cursor_timestamp: Last processed timestamp (None for initial run).

    """

    def __init__(self, country: str, cursor_timestamp: datetime | None = None) -> None:
        """Initialize connector state.

        Args:
            country: Country code.
            cursor_timestamp: Last processed timestamp.

        """
        self.country = country
        self.cursor_timestamp = cursor_timestamp

    def to_dict(self) -> dict[str, str | None]:
        """Convert state to dictionary.

        Returns:
            Dictionary with state information.

        """
        return {
            "country": self.country,
            "cursor_timestamp": (
                self.cursor_timestamp.isoformat() if self.cursor_timestamp else None
            ),
        }


class StateManager:
    """Manages connector state persistence in Snowflake.

    State is stored per country in a Snowflake table with append-only schema:
    - country (VARCHAR): Country code
    - cursor_timestamp (TIMESTAMP_NTZ): Last processed timestamp
    - inserted_at (TIMESTAMP_NTZ): When this record was inserted

    Multiple records can exist per country for historical tracking.
    When loading state, the latest record (by inserted_at) is returned.

    Attributes:
        country: Country code.
        state_config: Snowflake state configuration.
        metrics: Current run metrics.

    """

    def __init__(
        self,
        country: str,
        state_config: SnowflakeStateConfig,
    ) -> None:
        """Initialize state manager.

        Args:
            country: Country code.
            state_config: Snowflake state configuration.

        """
        self.country = country
        self.state_config = state_config
        self.metrics = RunMetrics()
        self._logger = None

    @property
    def logger(self):  # noqa: ANN201  # Prefect logger type not easily annotatable
        """Get Prefect logger (lazy initialization)."""
        if self._logger is None:
            from prefect import get_run_logger

            self._logger = get_run_logger()
        return self._logger

    def _ensure_state_table_exists(self, connector: SnowflakeConnector) -> None:
        """Create state table if it doesn't exist.

        Creates table with append-only schema:
        - country (VARCHAR): Country code
        - cursor_timestamp (TIMESTAMP_NTZ): Last processed timestamp
        - inserted_at (TIMESTAMP_NTZ): When this record was inserted

        No primary key to allow multiple records per country for historical tracking.

        Args:
            connector: Snowflake connector instance.

        """
        create_table_query = f"""
            CREATE TABLE IF NOT EXISTS
                {self.state_config.database}.{self.state_config.table_schema}.{self.state_config.table}
            (
                country VARCHAR(10) NOT NULL,
                cursor_timestamp TIMESTAMP_NTZ NOT NULL,
                inserted_at TIMESTAMP_NTZ NOT NULL
            )
        """

        connector.execute(create_table_query)
        self.logger.debug(
            "Ensured state table exists: %s.%s.%s",
            self.state_config.database,
            self.state_config.table_schema,
            self.state_config.table,
        )

    def load_cursor(self) -> datetime | None:
        """Load last cursor timestamp from Snowflake state table.

        Creates table if it doesn't exist on first run.
        Returns the most recent cursor based on inserted_at timestamp.

        Returns:
            Last cursor timestamp or None if no state exists.

        """
        connector = SnowflakeConnector.load(
            self.state_config.connector_block_name,
        )

        # Ensure state table exists (creates on first run)
        self._ensure_state_table_exists(connector)

        # Config values are trusted, only user input (country) is parameterized
        # Table identifier must be in SQL text (cannot be parameterized in Snowflake)
        fully_qualified_namespace = (
            f"{self.state_config.database}."
            f"{self.state_config.table_schema}."
            f"{self.state_config.table}"
        )
        query = f"""
            SELECT cursor_timestamp
            FROM {fully_qualified_namespace}
            WHERE country = %(country)s
            ORDER BY inserted_at DESC
            LIMIT 1
        """  # noqa: S608

        result = connector.fetch_one(
            query,
            parameters={
                "country": self.country,
            },
        )

        if result and result[0]:
            cursor = result[0]
            self.logger.info("Loaded cursor for %s: %s", self.country, cursor)
            return cursor

        self.logger.info("No cursor found for %s", self.country)
        return None

    def save_cursor(self, cursor_timestamp: datetime) -> None:
        """Save cursor timestamp to Snowflake state table.

        Creates table if it doesn't exist on first run.
        Appends a new record instead of updating existing state.

        Args:
            cursor_timestamp: Timestamp to save.

        """
        connector = SnowflakeConnector.load(
            self.state_config.connector_block_name,
        )

        # Ensure state table exists (creates on first run)
        self._ensure_state_table_exists(connector)

        # Config values are trusted, only user input is parameterized
        target_table = (
            f"{self.state_config.database}."
            f"{self.state_config.table_schema}."
            f"{self.state_config.table}"
        )
        insert_query = f"""
            INSERT INTO {target_table}
            (country, cursor_timestamp, inserted_at)
            VALUES (
                %(country)s,
                %(cursor_timestamp)s,
                CURRENT_TIMESTAMP()
            )
        """  # noqa: S608

        connector.execute(
            insert_query,
            parameters={
                "country": self.country,
                "cursor_timestamp": cursor_timestamp,
            },
        )

        self.logger.info(
            "Saved cursor for %s: %s",
            self.country,
            cursor_timestamp,
        )

    def init_metrics(self) -> RunMetrics:
        """Initialize run metrics.

        Returns:
            New RunMetrics instance.

        """
        self.metrics = RunMetrics()
        return self.metrics

    def update_metrics(
        self,
        events_processed: int = 0,
        events_sent: int = 0,
        api_calls: int = 0,
        batches: int = 0,
    ) -> None:
        """Update run metrics.

        Args:
            events_processed: Number of events processed.
            events_sent: Number of events sent.
            api_calls: Number of API calls made.
            batches: Number of batches processed.

        """
        if events_processed:
            self.metrics.increment_events_processed(events_processed)
        if events_sent:
            self.metrics.increment_events_sent(events_sent)
        if api_calls:
            self.metrics.increment_api_calls(api_calls)
        if batches:
            self.metrics.increment_batches(batches)

    def get_metrics_dict(self) -> dict[str, int]:
        """Get metrics as dictionary for Prefect artifacts.

        Returns:
            Dictionary with metric names and values.

        """
        return self.metrics.to_dict()
