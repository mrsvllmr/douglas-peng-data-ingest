"""Describes Prefect flow for SEO data to Funnel.io delivery."""

import sys
from datetime import datetime
from pathlib import Path

import pytz
from alert import send_msteams_notification
from config import Config
from queries import CRM_CAMPAIGN_QUERY, SEO_COSTS_QUERY
from senders import CRMCampaignSender, SeoCostsSender

from prefect import flow, task

sys.path.append(Path(__file__).parents[1])


@task(name="Extract and send SEO costs data from Snowflake")
def send_seo_costs_data(config: Config) -> None:
    """Extract and sends SEO Costs data to Funnel.io ."""
    sender = SeoCostsSender(config, "SEO Costs", SEO_COSTS_QUERY)
    sender.send_data()


@task(name="Extract and send CRM Campaign Data from Snowflake")
def send_crm_campaign_data(config: Config) -> None:
    """Extract and sends CRM Campaign data to Funnel.io ."""
    sender = CRMCampaignSender(config, "CRM Campaign Data", CRM_CAMPAIGN_QUERY)
    sender.send_data()


@flow(
    on_failure=[send_msteams_notification("funnel", event="failure")],
    on_crashed=[send_msteams_notification("funnel", event="crash")],
)
def snowflake_to_funnel(  # noqa: PLR0913, D417
    prefect_snowflake_block: str,
    debug_mode: int = 0,
    start_date: str | None = None,
    timezone: str = "Europe/Berlin",
    teams_webhook_url: str = "",  # noqa: ARG001
    teams_user_mentions: list[dict[str, str]] | None = None,  # noqa: ARG001
) -> None:
    """Extract data from Snowflake and send it to Funnel via email.

    Args:
        prefect_snowflake_block (str): Name of the Snowflake connection block
        debug_mode (bool): Debug mode switch
        start_date (date): Start date for the queries
        timezone: Timezone

    """
    start_date_param = None
    timezone_pytz = pytz.timezone(timezone)

    if start_date:
        start_date_param = (
            datetime.strptime(start_date, "%Y-%m-%d")
            .replace(tzinfo=timezone_pytz)
            .date()
        )

    start_date_param = start_date_param or datetime.now(tz=timezone_pytz).date()

    config = Config(
        prefect_snowflake_block=prefect_snowflake_block,
        debug_mode=bool(debug_mode),
        start_date=start_date_param,
        timezone=timezone,
    )

    send_seo_costs_data(config)
    send_crm_campaign_data(config)
