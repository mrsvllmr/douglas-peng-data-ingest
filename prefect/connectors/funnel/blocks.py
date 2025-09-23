"""Contains custom blocks for the connector."""

from pydantic import SecretStr

from prefect.blocks.core import Block


class SmtpCredentialsBlock(Block):
    """Prefect block for SMTP credentials."""

    smtp_sender_email: str
    smtp_receiver_email: str
    smtp_password: SecretStr
    smtp_server: str
