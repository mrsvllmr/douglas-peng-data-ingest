"""Contains custom models for the Funnel connector."""

from pydantic import SecretStr

from prefect.blocks.core import Block


class SmtpCredentialsBlock(Block):
    """Prefect block for SMTP credentials."""

    smtp_sender_email: str
    smtp_password: SecretStr
    smtp_server: str
    smtp_seo_costs_receiver_email: str
    smtp_crm_receivers_mapping: dict[str, str]
