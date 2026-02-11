"""Contains custom models for the Adtriba connector."""

from pydantic import SecretStr

from prefect.blocks.core import Block


class S3CredentialsBlock(Block):
    """Prefect block for S3 credentials."""

    s3_key_id: str
    s3_secret_key: SecretStr
    s3_bucket: str = "adtriba-import-abb4659a-3d04-11ee-91f0-eb4c1d749b4d"
