"""Class to upload Snowflake Tables to Azure Storage container."""

import shutil
from pathlib import Path

import pandas as pd
from azure.storage.blob import ContainerClient
from config import Config
from prefect_snowflake import SnowflakeConnector

from prefect import get_run_logger


class AzureBlobFileUploader:
    """Class to upload Snowflake Tables to Azure Storage container."""

    def __init__(
            self, config: Config,
    ) -> None:
        """Initialize Object of class AzureBlobFileUploader."""
        self._config = config
        self.logger = get_run_logger()

    def _create_temporary_directory(self) -> Path:
        """Create file directory to store csv files from Snowflake temporarily.

        Returns:
            Path: Path object to temporary directory.

        """
        source_table = self._config.source_table
        temporary_directory = Path.cwd().joinpath(
            "tmp", source_table,
        )
        Path.mkdir(temporary_directory, exist_ok=True, parents=True)

        self.logger.info("Created temporary directory %s.", temporary_directory)
        return temporary_directory

    def _delete_temporary_directory(self, temporary_directory: Path) -> None:
        """Delete file directory to store csv files from snwoflake temporarily.

        Args:
            temporary_directory (Path): Path object to temporary directory.

        """
        shutil.rmtree(temporary_directory)
        self.logger.info("Deleted temporary directory %s.", temporary_directory)

    def create_and_upload_file(self) -> None:
        """Create and upload csv file from Snowflake Table to Azure Blob."""
        with SnowflakeConnector.load(self._config.prefect_snowflake_block) as conn:
            result = conn.fetch_all(
                f"""
                SELECT * FROM
                 {self._config.source_database}.{self._config.source_schema}.{self._config.source_table}
                 {self._config.query_filter}
                """,  # noqa: S608
            )

        # use pandas to save csv to avoid scientific notation
        results_df = pd.DataFrame(result, columns=self._config.header)
        if results_df.shape[0] < self._config.threshold:
            self.logger.error(
                "The number of rows %d is below the defined threshold %d!",
                results_df.shape[0], self._config.threshold,
            )
            msg = (f"The number of rows ({results_df.shape[0]}) "
                   f"is below the defined threshold ({self._config.threshold})!")
            raise ValueError(msg)

        self.logger.info("The number of rows %d is above the defined threshold %d.",
                         results_df.shape[0], self._config.threshold,
                         )
        temporary_directory = self._create_temporary_directory()
        results_df.to_csv(Path(temporary_directory) / self._config.file_name,
                          index=False,
                          float_format="%.18f")

        container_client = ContainerClient.from_container_url(self._config.account_url)
        with Path.open(Path(temporary_directory) / self._config.file_name,
                       mode="rb") as data:
            container_client.upload_blob(
                name=str(Path(self._config.file_path) / self._config.file_name),
                data=data, overwrite=True)

        self._delete_temporary_directory(temporary_directory)
