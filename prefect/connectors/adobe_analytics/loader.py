import os
import shutil
import time
from collections import namedtuple
from datetime import date
from pathlib import Path
from typing import List, NamedTuple, Tuple

from adobe_analytics.config import Config
from adobe_analytics.files import DataFile, ManifestFile, SupportingFile
from prefect_snowflake import SnowflakeConnector
from snowflake.connector.cursor import SnowflakeCursor
from tabulate import tabulate

from prefect import get_run_logger
from prefect.artifacts import create_table_artifact


class AdobeAnalyticsFeedLoader:
    """Represents the extraction of a single (daily) Adobe Analytics data feed from an
    Azure Storage and loading it into Snowflake using the COPY INTO mechanism.

    First processes the information from the downloaded manifest, then loads and
    validates the raw data found (DataFile) and lookup files (SupportingFiles).

    Finally, copies the individual files into Snowflake tables.
    """

    def __init__(
        self,
        config: Config,
        feed_date: date,
        process_lookup_files: bool,
    ) -> None:
        self._config = config
        self.feed_date = feed_date
        self._process_lookup_files = process_lookup_files

        self._result_object: List[NamedTuple] = []
        self.logger = get_run_logger()

    def _create_temporary_directory(self, feed_date: date) -> Path:
        """Creates file directory to store Adobe Analytics data feed files temporarily.

        Args:
            feed_date (date): Feed date to be processed.

        Returns:
            Path: Path object to temporary directory.
        """
        feed_name = self._config.feed_name
        temporary_directory = Path.cwd().joinpath(
            "tmp", feed_name, feed_date.strftime("%Y-%m-%d")
        )
        os.makedirs(temporary_directory, exist_ok=True)

        self.logger.info(f"Created temporary directory {temporary_directory}.")
        return temporary_directory

    def _delete_temporary_directory(self, temporary_directory: Path) -> None:
        """Deletes file directory to store Adobe Analytics data feed files temporarily
        and its content.

        Args:
            temporary_directory (Path): Path object to temporary directory.
        """
        shutil.rmtree(temporary_directory)
        self.logger.info(f"Deleted temporary directory {temporary_directory}.")

    def execute(self) -> None:
        """Main function to load and process a single day of Adobe Analytics data feeds
        and copy into Snowflake table.
        """
        # Snowflake schema, stage and file format are created on each invocation but
        # only `IF NOT EXISTS`.
        self._create_snowflake_schema()
        self._create_snowflake_internal_stage()
        self._create_snowflake_file_format()

        self.logger.info(f"Starting to extract feeds for date {self.feed_date}…")
        temp_dir = self._create_temporary_directory(self.feed_date)

        manifest = ManifestFile(self._config, self.feed_date)
        lookup_file, data_files = manifest.process()

        if None in (lookup_file, data_files):
            self.logger.error(
                (
                    f"Could not find manifest at {self.feed_date} for feed "
                    f"{self._config.feed_name}. Check for file existence."
                )
            )
        else:
            # Process SupportingFile(s)
            extracted_files = lookup_file.process(temp_dir)
            supporting_files = [
                SupportingFile.from_filename(file, temp_dir, self._config)
                for file in extracted_files
            ]

            if self._process_lookup_files:
                self.logger.info(
                    f"Feed date {self.feed_date} is the most recent/last feed to be "
                    f"processed. COPYing latest LookupFile(s) to Snowflake…"
                )
                for supporting_file in supporting_files:
                    self._create_snowflake_table(supporting_file)

                self._stage_files(supporting_files, temp_dir)
                self._copy_into_snowflake_table(supporting_files)
            else:
                self.logger.info(
                    (
                        f"Lookup files are not copied to Snowflake because the current "
                        f"processed feed ({self.feed_date}) is not the most recent/last "
                        f"feed to be processed."
                    )
                )

            # Process DataFile(s)
            for data_file in data_files:
                data_file.download_file(temp_dir)
                data_file._verify_checksum()
                data_file.get_column_header_from_supporting_files(supporting_files)
                data_file.add_column_headers_to_file(supporting_files)

            self._create_snowflake_table(data_files[0])
            self._stage_files(data_files, temp_dir)
            self._copy_into_snowflake_table(data_files)

            self._save_result_object_as_artifact()
            self._delete_temporary_directory(temp_dir)
            self.logger.info(
                f"✅ Successfully extraced feeds for date {self.feed_date}!"
            )

    def _create_snowflake_schema(self) -> None:
        """Creates Snowflake schema for Adobe Analytics data feeds from Prefect Block
        configuration – if it does not exist."""

        with SnowflakeConnector.load(self._config.prefect_snowflake_block) as conn:
            conn.execute(
                (f"CREATE SCHEMA IF NOT EXISTS " f"{conn.database}.{conn.schema_};")
            )
            conn.execute((f"USE {conn.database}.{conn.schema_};"))
        self.logger.info(f"Created Snowflake schema{conn.schema_}.")

    def _create_snowflake_internal_stage(self) -> None:
        """Creates Snowflake internal stage for Adobe Analytics data feeds from Prefect
        Block configuration – if it does not exist."""
        internal_stage_name = self._config.internal_stage_name
        internal_stage_comment = self._config.internal_stage_comment
        encryption_type = self._config.encryption_type

        with SnowflakeConnector.load(self._config.prefect_snowflake_block) as conn:
            conn.execute(
                (
                    f"CREATE STAGE IF NOT EXISTS {internal_stage_name} "
                    f"COMMENT = '{internal_stage_comment}' "
                    f"ENCRYPTION = (TYPE = '{encryption_type}') "
                    f"DIRECTORY = (ENABLE = TRUE);"
                )
            )
        self.logger.info(f"Created Snowflake stage {internal_stage_name}.")

    def _create_snowflake_file_format(self) -> None:
        """Creates – or replaces – Snowflake file format for Adobe Analytics data feeds.

        The respective arguments for the file format correspond to the current structure
        of the TSV files of the Adobe Analytics data feeds.
        """
        file_format_name = self._config.file_format_name

        with SnowflakeConnector.load(self._config.prefect_snowflake_block) as conn:
            conn.execute(f"""
                CREATE OR REPLACE FILE FORMAT {file_format_name}
                TYPE = CSV
                FIELD_DELIMITER = '\t'
                RECORD_DELIMITER = '\n'
                COMPRESSION = auto
                PARSE_HEADER = TRUE
                REPLACE_INVALID_CHARACTERS = TRUE
                ERROR_ON_COLUMN_COUNT_MISMATCH = FALSE
                ENCODING = 'ISO88591';
            """)
        self.logger.info(f"Created Snowflake file format {file_format_name}.")

    def _stage_files(
        self,
        files_to_stage: List[DataFile] | List[SupportingFile],
        temporary_directory: Path,
    ) -> None:
        """Stages files to configured Snowflake internal stage. SupportingFiles will be
        staged with `OVERWRIRTE=TRUE`.

        Args:
            files_to_stage (List[DataFile] | List[SupportingFile]): List of files to be
            staged.
            temporary_directory (Path): Path to files to be staged.
        """
        if isinstance(files_to_stage[0], DataFile):
            is_overwrite = False
        elif isinstance(files_to_stage[0], SupportingFile):
            is_overwrite = True
        else:
            self.logger.error(
                f"{type(files_to_stage[0])} is not supported to be staged to Snowflake"
            )

        start_time = time.time()
        with SnowflakeConnector.load(self._config.prefect_snowflake_block) as conn:
            self.logger.info(
                (
                    f"Uploading {len(files_to_stage)} files to Snowflake stage "
                    f"{self._config.internal_stage_name} with OVERWRITE="
                    f"{str(is_overwrite).upper()}"
                )
            )
            for file in files_to_stage:
                file_path = temporary_directory / file.file_name
                cnx = conn.get_connection()
                with cnx.cursor() as cursor:
                    cursor.execute(
                        (
                            f"PUT file://{file_path} @{conn.database}.{conn.schema_}."
                            f"{self._config.internal_stage_name} "
                            f"OVERWRITE={str(is_overwrite).upper()};"
                        )
                    )
                    self.logger.info(f"Successfully uploaded {file.file_name}.")

        end_time = time.time()
        self.logger.info(f"Staged files in {end_time - start_time:.2f} seconds.")

    def _create_snowflake_table(self, file: DataFile | SupportingFile):
        """Creates Snowflake table from column headers. All columns will be of type
        `VARCHAR`. Snowflakes `COPY INTO` metadata columns are also added.

        Hint: As all DataFiles from a manifest always contain the identical columns, it
        is sufficient to provide any DataFile as an argument.

        Args:
            file (DataFile | SupportingFile): File to compute column headers.
        """
        columns = []
        for col in file.column_headers.split("\t"):
            columns.append(f'"{col}" VARCHAR')

        metadata_columns = {
            "FILENAME": "VARCHAR",
            "FILE_ROW_NUMBER": "INT",
            "FILE_CONTENT_KEY": "VARCHAR",
            "FILE_LAST_MODIFIED": "TIMESTAMP_NTZ",
            "START_SCAN_TIME": "TIMESTAMP_LTZ",
        }

        for key, value in metadata_columns.items():
            columns.append(f'"{key}" {value}')

        columns_sql = ",\n".join(columns)
        self.logger.debug(f"Table will be created with columns: {columns_sql}")

        with SnowflakeConnector.load(self._config.prefect_snowflake_block) as conn:
            conn.execute(
                (
                    f'CREATE TABLE IF NOT EXISTS "{file.table_name}" '
                    f"(\n{columns_sql}\n);"
                )
            )
        self.logger.info(f"Successfully created Snowflake table {file.table_name}.")

    def _copy_into_snowflake_table(
        self, staged_files: List[DataFile] | List[SupportingFile]
    ) -> None:
        """Copies staged files into table using Snowflakes `COPY INTO` mechanism.

        Execution will be aborted if staged file could not be successfully copied into
        table. Also copied files won't be deleted from stage to ensure that a single
        file is not going to be copied twice into the table potentially resulting in
        duplicates.

        Args:
            staged_files (List[DataFile] | List[SupportingFile]): Files to copy into
            table.
        """
        start_time = time.time()

        def build_copy_command(
            table_name: str,
            file_names: List[str],
            force: bool,
            snfl_connector: SnowflakeConnector,
        ) -> str:
            """Builds SQL statement for `COPY INTO` execution dependent on file type.

            Args:
                table_name (str): Snowflake target table.
                file_names (List[str]): Files to copy into `target_table`.
                force (bool): Specifies whether to load all files, regardless of whether
                they’ve been loaded previously.

            Returns:
                sql_cmd (str): SQL `COPY INTO` statement
            """
            sql_cmd = f"""
                COPY INTO {snfl_connector.database}.{snfl_connector.schema_}.{table_name}
                FROM @{self._config.internal_stage_name}
                FILES = ({', '.join(file_names)})
                FILE_FORMAT = (FORMAT_NAME = '{self._config.file_format_name}')
                MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
                ON_ERROR = ABORT_STATEMENT
                PURGE = FALSE
                FORCE = {str(force).upper()}
                LOAD_UNCERTAIN_FILES = FALSE
                RETURN_FAILED_ONLY = FALSE
                INCLUDE_METADATA = (
                    FILENAME = METADATA$FILENAME,
                    FILE_ROW_NUMBER = METADATA$FILE_ROW_NUMBER,
                    FILE_CONTENT_KEY = METADATA$FILE_CONTENT_KEY,
                    FILE_LAST_MODIFIED = METADATA$FILE_LAST_MODIFIED,
                    START_SCAN_TIME = METADATA$START_SCAN_TIME
                )
                ;
            """
            self.logger.debug(f"Generated SQL command: {sql_cmd}")
            return sql_cmd

        def execute_copy_command(table_name: str, file_names: List[str], force: bool):
            """Executes the `COPY INTO` SQL command against Snowflake and creates a
            Prefect artifact object.

            Args:
                table_name (str): Name of Snowflake table.
                file_names (List[str]): Names of stages files.
                force (bool): Whether to COPY INTO files which were already copied.
                    Useful for updating SupportingFiles where filename is always the
                    same.

            Raises:
                Exception: Raised when file couldn't be copied successfully.
            """
            self.logger.info(
                f"COPYing files {str(file_names)} INTO table {table_name}…"
            )
            with SnowflakeConnector.load(self._config.prefect_snowflake_block) as conn:
                cnx = conn.get_connection()

                with cnx.cursor() as cursor:
                    cur = cursor.execute(
                        build_copy_command(table_name, file_names, force, conn)
                    )
                    if cur:
                        result = cur.fetchall()
                        result_object = self._build_result_object(cur, result, log=True)

                        for result_row in result_object:
                            if result_row.status != "LOADED":
                                self.logger.warning(
                                    (
                                        f"Status of loading file {result_row.file} is "
                                        f"{result_row.status} ({result_row.first_error}"
                                        f")."
                                    )
                                )
                    else:
                        msg = (
                            f"File {file_names} was not loaded successfully into "
                            f"Snowflake table {table_name}. Please check Snowflake "
                            f"query history."
                        )
                        self.logger.error(msg)
                        raise Exception(msg)

                self.logger.debug(
                    (
                        f"Successfully copied file {file_names} into "
                        f"Snowflake table {table_name}."
                    )
                )

        # DataFiles and SupportingFiles (LookUp tables) have a slightly differnt COPY
        # INTO command reflecting their individual properties. DataFiles are loaded
        # altogether whereas SupportingFiles are loaded individually.
        if isinstance(staged_files[0], DataFile):
            # Snowflake wants individual files to be quoted
            quoted_file_names = []
            for staged_file in staged_files:
                quoted_file_names.append(f"'{staged_file.file_name}'")

            table_name = staged_files[0].table_name
            execute_copy_command(table_name, quoted_file_names, False)

        elif isinstance(staged_files[0], SupportingFile):
            for staged_file in staged_files:
                file_name = [f"'{staged_file.file_name}.gz'"]
                table_name = staged_file.table_name

                if not file_name == "column_headers.tsv.gz":
                    execute_copy_command(table_name, file_name, True)

        else:
            msg = f"Copying files of type {type(staged_files[0])} is not supported."
            self.logger.error(msg)
            raise Exception(msg)

        end_time = time.time()
        self.logger.info(f"Copied files in {end_time - start_time:.2f} seconds.")

    def _build_result_object(
        self, cursor: SnowflakeCursor, results: List[Tuple[str]], log=False
    ) -> List[NamedTuple]:
        """Builds a list of NamedTuples from Snowflake column metadata.

        Args:
            cursor (SnowflakeCursor): SnowflakeCursor containing column headers.
            results (List[Tuple[str]]): Contains column values.
            log (bool, optional): Logs result to console if True. Defaults to False.

        Returns:
            List[NamedTuple]: Object containing returned result from Snowflake query.
        """
        ResultRow = namedtuple("ResultRow", [col.name for col in cursor.description])

        result_object = []
        for result in results:
            result_object.append(ResultRow(*result))

        if log:
            self._log_result_object(result_object)

        self._result_object.extend(result_object)
        return result_object

    def _log_result_object(self, result_object: List[NamedTuple]):
        """Logs returned result from Snowflake query to console using Tabulate.

        Args:
            result_object (List[NamedTuple]): Object containing returned result from
            Snowflake query.
        """
        table_data = [result_row._asdict() for result_row in result_object]
        self.logger.info(f'\n{tabulate(table_data, headers="keys", tablefmt="pretty")}')

    def _save_result_object_as_artifact(self):
        """Saves Snowflake query result from COPY INTO execution as Prefect artifact.

        Each individual COPY INTO commands results in a new artifact. Each artifact is
        saved under an individual feed name.
        """
        table_data = [result_row._asdict() for result_row in self._result_object]

        create_table_artifact(
            key=f"{self._config.feed_name}".lower().replace(".", "-"),
            table=table_data,
            description=(
                f"# 🖨️ COPY INTO status | {self._config.feed_name.upper()} | "
                f"{self.feed_date}"
            ),
        )  # type: ignore

        self.logger.info(f"Created Prefect Artifact with {len(table_data)} rows.")
