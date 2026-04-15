"""Local debug entrypoint for Epay Connector.

This script facilitates local development and debugging by running the
Prefect flow with test parameters without requiring a full Prefect deployment.

Usage:
    python prefect/connectors/epay/local_debug_entrypoint.py
"""

import logging
import sys
from datetime import UTC, datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

from config import EpayConfig, SnowflakeDestination
from main import epay_to_snowflake

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)

if __name__ == "__main__":
    config = EpayConfig(
        path="/public/out",
        env="DEV",
        dataset_name="epay",
        initial_value=datetime(2025, 1, 1, tzinfo=UTC),
        end_value=datetime(2025, 1, 10, tzinfo=UTC),
        dev_mode=True,
        sample_size=100,
        snowflake_config=SnowflakeDestination(
            snowflake_destination_block="snowflake-epay-connector-qa",
        ),
    )
    epay_to_snowflake(config=config)
