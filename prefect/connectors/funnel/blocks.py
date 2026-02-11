"""Contains custom blocks for the Funnel connector."""

import base64
import logging
import os

from models import SmtpCredentialsBlock
from prefect_snowflake.credentials import SnowflakeCredentials
from prefect_snowflake.database import SnowflakeConnector
from pydantic import SecretStr

from prefect.settings import PREFECT_API_URL


def decode_private_key(env_var: str) -> str | None:
    """Decode base64 encoded private key from environment variable.

    Since multi-line secrets in Azure Pipelines are not correctly resolved in
    environment variables, an encrypted private key must be encoded.

    Args:
        env_var (str): Environment variable name with base64 encrypted private key.

    Returns:
        Optional[str]: Decrypted private key.

    """
    logger = logging.getLogger(__name__)

    base64_private_key = os.environ.get(env_var)

    if base64_private_key:
        return base64.b64decode(base64_private_key).decode("utf-8")
    logger.warning("%s environment variable is not set.", env_var)
    return None


snowflake_credentials_send_cost_to_funnel_prd = SnowflakeCredentials(
    user="PREFECT",
    private_key=decode_private_key("PREFECT_SNOWFLAKE_PRIVATE_KEY"),
    private_key_passphrase=os.environ.get("PREFECT_SNOWFLAKE_PRIVATE_KEY_PASSPHRASE"),
    account="ub50861.west-europe.azure",
    role="S_SEND_SEO_COST_MAIL_TO_FUNNEL",
)


snowflake_send_cost_to_funnel_prd = SnowflakeConnector(
    database="STG_PRD",
    warehouse="DATA_SUPPLY_PRD",
    schema_="X_EXCEL",
    credentials=snowflake_credentials_send_cost_to_funnel_prd,
)


smtp_credentials = SmtpCredentialsBlock(
    smtp_sender_email=os.environ.get("SMTP_SENDER_EMAIL_FUNNEL", ""),
    smtp_seo_costs_receiver_email=os.environ.get("SMTP_SEO_COSTS_EMAIL_FUNNEL", ""),
    smtp_password=SecretStr(os.environ.get("SMTP_PASSWORD_FUNNEL", "")),
    smtp_server=os.environ.get("SMTP_SERVER_FUNNEL", ""),
    smtp_crm_receivers_mapping={
        "sms": os.environ.get("SMTP_CRM_CHANNEL_EMAIL_SMS_FUNNEL", ""),
        "email": os.environ.get("SMTP_CRM_CHANNEL_EMAIL_EMAIL_FUNNEL", ""),
        "push": os.environ.get("SMTP_CRM_CHANNEL_EMAIL_PUSH_FUNNEL", ""),
        "inbox": os.environ.get("SMTP_CRM_CHANNEL_EMAIL_INBOX_FUNNEL", ""),
    },
)


# Register blocks based on their environment scope
if any(
    uri in PREFECT_API_URL.value()
    for uri in ["localhost", "prefect-dev", "prefect-stg"]
):
    # Currently no dev/stg only secret implemented
    pass
else:
    # Currently no prd only secret implemented
    pass

# Register environment independent blocks
snowflake_credentials_send_cost_to_funnel_prd.save(
    name="snowflake-credentials-send-cost-to-funnel-prd",
    overwrite=True,
)
snowflake_send_cost_to_funnel_prd.save(
    name="snowflake-send-costs-to-funnel-prd",
    overwrite=True,
)
smtp_credentials.save(name="smtp-credentials", overwrite=True)
