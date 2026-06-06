"""Models for the MongoDB Gift Card Archive connector."""

from __future__ import annotations

from pydantic import Field, SecretStr

from prefect.blocks.core import Block


class MongoDbCredentials(Block):
    """Prefect block storing MongoDB connection credentials.

    This block stores individual components of a MongoDB connection string
    and builds the URI securely. The final format is:
    ``<protocol>://<db_username>:<db_password>@<host>/?appName=<app_name>``

    Note: The MongoDB Gift Card Archive uses a single production instance
    for all environments (DEV, QA, PROD).
    """

    _block_type_name = "MongoDB Credentials"
    _block_type_slug = "mongodb-credentials"
    _logo_url = "https://static.cdnlogo.com/logos/m/30/mongodb-icon.svg"
    _description = "Store MongoDB connection credentials (components)."

    protocol: str = Field(
        default="mongodb+srv",
        title="Protocol",
        description="MongoDB protocol: 'mongodb' or 'mongodb+srv'",
    )
    db_username: str = Field(
        ...,
        title="Database Username",
        description="MongoDB username for authentication",
    )
    db_password: SecretStr = Field(
        ...,
        title="Database Password",
        description="MongoDB password for authentication (stored as secret)",
    )
    host: str = Field(
        ...,
        title="Host",
        description="MongoDB host address or cluster name",
    )
    app_name: str = Field(
        ...,
        title="Application Name",
        description="Application name for MongoDB connection",
    )
    database: str | None = Field(
        default=None,
        title="Database",
        description=(
            "Optional default database name. "
            "Overrides the database in the connector config when set."
        ),
    )
