"""Prefect flow for extracting Adjust reports and loading them into Snowflake."""

import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pandas as pd
from alert import send_msteams_notification
from prefect_snowflake import SnowflakeConnector
from snowflake.connector.pandas_tools import write_pandas

from prefect import flow

SCRIPT_DIR = Path(__file__).resolve().parent
sys.path.append(str(SCRIPT_DIR.parent))

from adjust.client import AdjustClient  # noqa: E402
from adjust.config import Config  # noqa: E402


@flow(
    on_failure=[send_msteams_notification("adjust", event="failure")],
    on_crashed=[send_msteams_notification("adjust", event="crash")],
)
def adjust_to_snowflake(  # noqa: PLR0913, D417
    app_tokens: str,
    dimensions: str,
    metrics: str,
    days_to_sync: int,
    prefect_snowflake_block: str,
    tablename: str,
    sync_date: datetime | None = None,
    teams_webhook_url: str = "",  # noqa: ARG001
    teams_user_mentions: list[dict[str, str]] | None = None,  # noqa: ARG001
) -> None:
    """Fetch data from Adjust and load it into Snowflake.

    Args:
        app_tokens (str): Comma separated list of app tokens.
        dimensions (str): Comma separated list of dimensions.
        metrics (str): Comma separated list of metrics.
        days_to_sync (int): Number of days of the lookbehind window.
        prefect_snowflake_block (str): Identifier to load SnowflakeConnector.
        tablename (str): The resulting tablename (DB + Schema reused from
            SnowflakeConnection).
        sync_date (date): The date this flow is executed for. Typically, yesterday.

    """
    config = Config(
        app_tokens=app_tokens,
        dimensions=dimensions,
        metrics=metrics,
        days_to_sync=days_to_sync,
        tablename=tablename,
    )

    if sync_date is None:
        sync_date = datetime.now(tz=UTC).date() - timedelta(days=1)

    c = AdjustClient(config)
    report_data = c.get_reports_as_df(sync_date)
    report_data["_inserted_at"] = pd.Timestamp("now")

    with SnowflakeConnector.load(prefect_snowflake_block) as conn:
        # Ensure that the target schema exists...
        conn.execute(
            f"CREATE SCHEMA IF NOT EXISTS {conn.database}.{conn.schema_};",
        )
        conn.execute(f"USE {conn.database}.{conn.schema_};")

        cnx = conn.get_connection()
        res = write_pandas(
            cnx,
            report_data,
            config.tablename,
            database=conn.database,
            schema=conn.schema_,
            auto_create_table=True,
        )

        if not res[0]:
            msg = "Failed to write data to Snowflake"
            raise RuntimeError(msg)
