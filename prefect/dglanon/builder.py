"""Builds SQL queries for dbt GDPR anonymization tasks."""

import importlib

from .config import DglAnonConfig
from .queries import (
    ANONYMIZATION_LOG_APPEND,
    ANONYMIZATION_UPDATE,
    CANCELLATION_SNAPSHOT,
    CREATE_ANONYMIZED_RECORDS,
)


class DglQueryBuilder:
    """Builds SQL queries for GDPR anonymization based on dbt schema metadata."""

    def __init__(self, config: DglAnonConfig) -> None:
        """Initialize DglQueryBuilder.

        Args:
            config: The DglAnonConfig object.

        """
        self._config = config

    def _build_custom_query(
        self, item: dict, anon_table_name: str, source_table: str, query_name: str,
    ) -> None | str:
        """Build a custom query if defined in the dbt node metadata.

        Args:
            item: A dictionary representing a dbt node with metadata.
            anon_table_name: Name of the temporary anonymized table.
            source_table: Name of the source table to anonymize.
            query_name: Name of the custom query to look for in metadata.

        Returns:
            The formatted custom query string if found, otherwise None.

        """
        # We assume that the configuration exists and is correct
        anon = item["meta"]["dgl_anon"]
        # First we need to check if custom queries are defined for this object:
        if query := anon.get(query_name):
            current_package = __package__
            module = importlib.import_module(".queries", package=current_package)
            q = getattr(module, query)
            # Return the formatted query string directly
            return q.format(
                anon_table_name=anon_table_name,
                source_table_name=source_table,
                cancellation_table=self._config.cancellation_table,
            )
        # If no custom query is found
        return None

    def get_cancellation_snapshot_query(self) -> str:
        """Build the query to create a snapshot of the cancellation table."""
        # Return the formatted query string directly
        return CANCELLATION_SNAPSHOT.format(
            snapshot_table=self._config.cancellation_table,
            core_table=self._config.cancellation_table_core,
            sampling_filter=self._config.sampling_filter,
        )

    # Transform columns
    def get_anonymized_record_query(
        self,
        item: dict,
        source_table: str,
        anon_columns: list[dict],
        anon_table_name: str,
    ) -> str:
        """Build the query to create anonymized records in a temporary table.

        Args:
            item: A dictionary representing a dbt node with metadata.
            source_table: Name of the source table to anonymize.
            anon_columns: List of column dictionaries that need anonymization.
            anon_table_name: Name of the temporary anonymized table to create.

        Returns:
            SQL query string to create anonymized records.

        """
        # Check for custom queries
        if query_anonymize := self._build_custom_query(
            item, anon_table_name, source_table, "query_anonymize",
        ):
            return query_anonymize

        # For normal processing, collect anonymization info from field definitions
        # Format indentations for readability
        sep = "\n        , "  # 8 spaces indentation + comma and space
        cancellation_join_keys = item["meta"]["dgl_anon"]["cancellation_join_keys"]
        cancellation_join_condition = " and ".join(
            f"a.{k} = l.{v}" for k, v in cancellation_join_keys.items()
        )
        # Ensure source_field_names fits within line limits
        all_cols = item["columns"]
        cancellation_fields = self._config.cancellation_fields
        source_field_names = ", ".join(
            n for n in all_cols if n not in cancellation_fields
        )
        anonymized_fields = sep.join(
            f"{c['meta']['dgl_anon']['rule']} as {c['name']}"
            for c in anon_columns
        )
        source_pk_items = item["meta"]["dgl_anon"]["source_table_primary_keys"].items()
        primary_keys = sep.join(
            f"{v} as {k}"
            for k, v in source_pk_items
            if k not in self._config.cancellation_fields
        )
        if primary_keys:
            primary_keys += sep
        aux_fields = primary_keys + sep.join(self._config.cancellation_fields)

        # Return the formatted query string directly
        return CREATE_ANONYMIZED_RECORDS.format(
            anon_table_name=anon_table_name,
            cancellation_table=self._config.cancellation_table,
            source_field_names=source_field_names,
            source_table_name=source_table,
            cancellation_join_condition=cancellation_join_condition,
            anonymized_fields=anonymized_fields,
            auxiliary_fields=aux_fields,
        )

    def get_anonymization_update_query(
        self,
        item: dict,
        source_table: str,
        anon_columns: list[dict],
        anon_table_name: str,
    ) -> str:
        """Build the query to update the source table with anonymized data.

        Args:
            item: A dictionary representing a dbt node with metadata.
            source_table: Name of the source table to update.
            anon_columns: List of column dictionaries that were anonymized.
            anon_table_name: Name of the temporary anonymized table.

        Returns:
            SQL query string to update the source table with anonymized data.

        """
        # Check for custom query first
        if query_update := self._build_custom_query(
            item, anon_table_name, source_table, "query_update",
        ):
            return query_update

        sep = "\n    , "  # 4 spaces indentation + comma and space
        source_pk_items = item["meta"]["dgl_anon"]["source_table_primary_keys"].items()
        update_condition = " and ".join(
            f"s.{k} = a.{v}" for k, v in source_pk_items
        )
        update_fields = sep.join(
            f"s.{c['name']} = a.{c['name']}" for c in anon_columns
        )

        # Return the formatted query string directly
        return ANONYMIZATION_UPDATE.format(
            source_table_name=source_table,
            anon_table_name=anon_table_name,
            update_condition=update_condition,
            update_fields=update_fields,
        )

    def get_anonymization_log_query(
        self,
        source_table: str,
        anon_table_name: str,
    ) -> str:
        """Build the query to log the anonymization operation.

        Args:
            source_table: Name of the source table that was anonymized.
            anon_table_name: Name of the temporary anonymized table.

        Returns:
            SQL query string to log the anonymization operation to the log table.

        """
        # Return the formatted query string directly
        return ANONYMIZATION_LOG_APPEND.format(
            log_table_name=self._config.log_table_name,
            source_table_name=source_table,
            anon_table_name=anon_table_name,
        )
