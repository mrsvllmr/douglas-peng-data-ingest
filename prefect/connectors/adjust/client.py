"""Module for API client code related to Adjust."""

from datetime import date, timedelta
from io import StringIO

import pandas as pd
import requests
from adjust.config import Config
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry


class AdjustClient:
    """Client to get csv reports from Adjust."""

    ENDPOINT_URL = "https://automate.adjust.com/reports-service/csv_report"

    def __init__(self, config: Config) -> None:
        """Initialize all variables.

        Args:
            config: Config object holding required and or optional parameter.

        """
        self.api_token = config.api_token
        self.app_tokens = config.app_tokens
        self.dimensions = config.dimensions
        self.metrics = config.metrics
        self.days_to_sync = config.days_to_sync
        self.header = {"Authorization": f"Bearer {self.api_token:s}"}

        self.session = None
        self._init_session()

    def _init_session(self) -> None:
        retry = Retry(
            total=5,
            backoff_factor=5,
            status_forcelist=[429, 500, 502, 503, 504],
            raise_on_status=False,
        )

        adapter = HTTPAdapter(max_retries=retry)

        self.session = requests.Session()
        self.session.mount("http://", adapter)
        self.session.mount("https://", adapter)

    def get_reports_as_df(self, sync_date: date) -> pd.DataFrame:
        """Get csv reports for a date range and return them as a single pd.DataFrame."""
        dataframes = []

        from_date = sync_date - timedelta(days=self.days_to_sync)

        while from_date <= sync_date:
            dataframes.append(
                self._get_report_as_df(from_date, from_date),
            )

            # renew session to avoid slowdowns, happening after a bunch of API calls
            self._init_session()
            from_date += timedelta(days=1)

        return pd.concat(dataframes)

    def _get_report_as_df(self, from_date: date, to_date: date) -> pd.DataFrame:
        raw_data = self._get_report(from_date, to_date).text

        if raw_data:
            return pd.read_csv(StringIO(raw_data))

        return pd.DataFrame()

    def _get_report(self, from_date: date, to_date: date) -> requests.Response:
        params = {
            "date_period": f"{from_date}:{to_date}",
            "dimensions": ",".join(self.dimensions),
            "metrics": ",".join(self.metrics),
            "utc_offset": "01:00",
            "app_token__in": ",".join(self.app_tokens),
        }

        res = self.session.get(headers=self.header, url=self.ENDPOINT_URL,
                               params=params)

        res.raise_for_status()

        return res
