import os
import sys
from datetime import date, timedelta

import pandas as pd
from alert import create_on_failure_hook
from prefect_snowflake import SnowflakeConnector
from snowflake.connector.pandas_tools import write_pandas

from prefect import flow

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
sys.path.append(os.path.dirname(SCRIPT_DIR))

from adjust.client import AdjustClient
from adjust.config import Config


@flow(on_failure=[create_on_failure_hook("adjust")])
def adjust_to_snowflake(  # noqa: PLR0913, D417
    app_tokens: str,
    dimensions: str,
    metrics: str,
    days_to_sync: int,
    prefect_snowflake_block: str,
    tablename: str,
    sync_date: date | None = None,
    teams_webhook_url: str = "",  # noqa: ARG001
    teams_user_mentions: list[dict[str, str]] | None = None,  # noqa: ARG001
):
    """Fetches data from Adjust and loads it into Snowflake

    Args:
        app_tokens (str): Comma separated list of app tokens.
        dimensions (str): Comma separated list of dimensions.
        metrics (str): Comma separated list of metrics.
        days_to_sync (int): Number of days of the lookbehind window.
        prefect_snowflake_block (str): Identifier to load SnowflakeConnector.
        tablename (str): The resulting tablename (DB + Schema will be reused from SnowflakeConnection))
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
        sync_date = date.today() - timedelta(days=1)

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
        # https://docs.snowflake.com/developer-guide/python-connector/python-connector-api#module-snowflake-connector-pandas-tools
        # res = tuple (success, num_chunks, num_rows, output)
        res = write_pandas(
            cnx,
            report_data,
            config.tablename,
            database=conn.database,
            schema=conn.schema_,
            auto_create_table=True,
        )

        assert res[0]
