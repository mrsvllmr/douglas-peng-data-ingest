"""Data class definition for a DGL anonymization task."""
from dataclasses import dataclass


@dataclass(frozen=True)
class DglAnonTask:
    """Represents a single anonymization task with associated queries.

    Attributes:
        name: Identifier for the task (usually the source table name).
        qa: SQL query to create anonymized records in a temporary table.
        qu: SQL query to update the source table with anonymized data.
        ql: SQL query to log the anonymized records.

    """

    name: str
    qa: str
    qu: str
    ql: str
