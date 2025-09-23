import os
import shutil
import time
import pandas as pd
from collections import namedtuple
from datetime import date
from pathlib import Path
from typing import List, NamedTuple, Tuple
from config import Config
from files import FTPFiles

from prefect_snowflake import SnowflakeConnector
from snowflake.connector.cursor import SnowflakeCursor
from tabulate import tabulate
from prefect import get_run_logger
from prefect.artifacts import create_table_artifact


class FTPFeedLoader:

    def __init__(
        self,
        config: Config,
        feed_date: date
    ) -> None:
        self._config = config
        self.feed_date = feed_date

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
            "tmp", feed_name, feed_date.strftime("%Y%m%d")
        )
        os.makedirs(temporary_directory, exist_ok=True)

        self.logger.info(f"Created temporary directory {temporary_directory}.")
        return temporary_directory

    def _delete_temporary_directory(self, temporary_directory: Path) -> None:
        """Deletes file directory to store FTP files temporarily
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

        feed_loader = FTPFiles(self._config, self.feed_date, temp_dir)
        feed_loader._get_ftp_files()
        data_files,  column_names =feed_loader._relevant_files(temp_dir)

        self._create_snowflake_table(column_names)
        self._stage_files(data_files, temp_dir)
        self._copy_into_snowflake_table(data_files)

        self._checks(column_names)
        #feed_loader._move_file(data_files, temp_dir) - can only be activate after switching off the talend job
        self._delete_temporary_directory(temp_dir)
        self.logger.info(
                f"✅ Successfully extraced feeds for date {self.feed_date}!"
            )

    def _create_snowflake_schema(self) -> None:
        """Creates Snowflake schema for data feeds from Prefect Block
        configuration – if it does not exist."""
        with SnowflakeConnector.load(self._config.prefect_snowflake_block) as conn:
            conn.execute(
                (f"CREATE SCHEMA IF NOT EXISTS " f"{conn.database}.{conn.schema_};")
            )
            conn.execute((f"USE {conn.database}.{conn.schema_};"))
        self.logger.info(f"Created Snowflake schema{conn.schema_}.")

    def _create_snowflake_internal_stage(self) -> None:
        """Creates Snowflake internal stage for FTP data feeds from Prefect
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
                FIELD_DELIMITER = ';'
                RECORD_DELIMITER = '\n'
                COMPRESSION = auto
                PARSE_HEADER = TRUE
                REPLACE_INVALID_CHARACTERS = TRUE
                ERROR_ON_COLUMN_COUNT_MISMATCH = FALSE
                ENCODING = 'UTF-8'
                TRIM_SPACE = TRUE
                EMPTY_FIELD_AS_NULL = FALSE;
            """)
        self.logger.info(f"Created Snowflake file format {file_format_name}.")
    
    def _create_snowflake_table(self, column_names: List[str])-> None:
        """Creates Snowflake table from column headers if not exists. All columns will be of type
        `VARCHAR`. Snowflakes `COPY INTO` metadata columns are also added.

        Args:
            column_names (List[str]): Name of Snowflake table columns.
        """
        target_table = self._config.target_table
        columns = []
        for col in column_names.split(";"):
            columns.append(f'{col} VARCHAR')
        metadata_columns = {
            "_COUNTRY_CD": "VARCHAR",
	        "_INPUT_FILENAME":"VARCHAR",
	        "_ROW_NR": "NUMBER",
	        "_DQ_ST": "VARCHAR",
	        "_DQ_ERR_MSG": "VARCHAR",
	        "_RUN_ID": "NUMBER",
            "_INSERTED_AT": "TIMESTAMP_NTZ"
        }

        for key, value in metadata_columns.items():
            columns.append(f'"{key}" {value}')
        columns_sql = ",\n".join(columns)
        self.logger.debug(f"Table will be created with columns: {columns_sql}")

        with SnowflakeConnector.load(self._config.prefect_snowflake_block) as conn:
            conn.execute(
                (
                    f'CREATE TABLE IF NOT EXISTS {target_table} '
                    f"(\n{columns_sql}\n);"
                )
            )
        self.logger.info(f"Successfully created Snowflake table {target_table}.")

    def _stage_files(self, files_to_stage: list, temporary_directory: Path ) -> None:
        """Stages files to configured Snowflake internal stage. SupportingFiles will be
        staged with `OVERWRIRTE=TRUE`.

        Args:
            files_to_stage (List): List of files to be
            staged.
            temporary_directory (Path): Path to files to be staged.
        """
        is_overwrite = True
        with SnowflakeConnector.load(self._config.prefect_snowflake_block) as conn:
            self.logger.info(
                (
                    f"Uploading {len(files_to_stage)} files to Snowflake stage "
                    f"{self._config.internal_stage_name} with OVERWRITE="
                    f"{str(is_overwrite).upper()}"
                )
            )
            for file in files_to_stage:
                filename = file 
                self.logger.info(filename)
                file_path = temporary_directory  / filename
                self.logger.info(file_path)
                cnx = conn.get_connection()
                with cnx.cursor() as cursor:
                    cursor.execute(
                        (
                            f"PUT file://{file_path} @{conn.database}.{conn.schema_}."
                            f"{self._config.internal_stage_name} "
                            f"OVERWRITE={str(is_overwrite).upper()};"
                        )
                    )
                self.logger.info(f"Successfully uploaded {filename}.")

    def _copy_into_snowflake_table(self, staged_files: list) -> None:
        """Copies staged files into table using Snowflakes `COPY INTO` mechanism.

        Execution will be aborted if staged file could not be successfully copied into
        table. Also copied files won't be deleted from stage to ensure that a single
        file is not going to be copied twice into the table potentially resulting in
        duplicates.

        Args:
            staged_files (List[DataFile] | List[SupportingFile]): Files to copy into
            table.
        """
        def build_copy_command(target_table: str,
            file_names: List[str],
            force: bool,
            snfl_connector: SnowflakeConnector,
        ) -> str:
            """Builds SQL statement for `COPY INTO` execution dependent on file type.

            Args:
                target_table (str): Snowflake target table.
                file_names (List[str]): Files to copy into `target_table`.
                force (bool): Specifies whether to load all files, regardless of whether
                they’ve been loaded previously.

            Returns:
                sql_cmd (str): SQL `COPY INTO` statement
            """
            sql_cmd = f"""
                COPY INTO {snfl_connector.database}.{snfl_connector.schema_}.{target_table}
                FROM @{self._config.internal_stage_name}
                FILES = ({', '.join(file_names)})
                MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
                FILE_FORMAT = (FORMAT_NAME = '{self._config.file_format_name}')
                ON_ERROR = ABORT_STATEMENT
                PURGE = FALSE
                FORCE = {str(force).upper()}
                LOAD_UNCERTAIN_FILES = FALSE
                RETURN_FAILED_ONLY = FALSE
                INCLUDE_METADATA = (
                    _INPUT_FILENAME = METADATA$FILENAME,
                    _ROW_NR= METADATA$FILE_ROW_NUMBER,
                    _INSERTED_AT = METADATA$START_SCAN_TIME
                )
                ;
            """
            self.logger.debug(f"Generated SQL command: {sql_cmd}")
            return sql_cmd

        def execute_copy_command(target_table: str, file_names: List[str], force: bool) -> None:
            """Executes the `COPY INTO` SQL command against Snowflake and creates a
            Prefect artifact object.

            Args:
                target_table (str): Name of Snowflake table.
                file_names (List[str]): Names of stages files.
                force (bool): Whether to COPY INTO files which were already copied.

            Raises:
                Exception: Raised when file couldn't be copied successfully.
            """
            self.logger.info(
                f"COPYing files {str(file_names)} INTO table {target_table}…"
            )
            with SnowflakeConnector.load(self._config.prefect_snowflake_block) as conn:
                cnx = conn.get_connection()

                with cnx.cursor() as cursor:
                    cur = cursor.execute(
                        build_copy_command(target_table, file_names, force, conn)
                    )
                    if cur:
                        self.logger.info((
                        f"Successfully copied file {file_names} into "
                        f"Snowflake table {target_table}."))

                    else:
                        msg = (
                            f"File {file_names} was not loaded successfully into "
                            f"Snowflake table {target_table}. Please check Snowflake "
                            f"query history."
                        )
                        self.logger.error(msg)
                        raise Exception(msg)

        target_table = self._config.target_table
        # Determine relevant files and add .gz at the end
        quoted_file_names = []
        for staged_file in staged_files:
            file = staged_file + ".gz"
            quoted_file_names.append(f"'{file}'")
        execute_copy_command(target_table, quoted_file_names, False)

    def _checks(self, column_names: List[str]) -> None:
        """Executes UPDATE commands against Snowflake and write the results of the columns_check in the column dq_err_msg

            Args:
                column_names (List[str]): Name of Snowflake table columns.
            """
        def determine_rules()-> pd.DataFrame:
            """Load rules from Snowflake table seed_column_check in pandas dataframe.

            Returns:
                rule_list (dataframe): Dataframe containing column_name, rule and error_message
            """
            with SnowflakeConnector.load(self._config.prefect_snowflake_block) as conn:
                cnx = conn.get_connection()

                sql_cmd = f"""select column_name, 'REGEXP_LIKE(' || column_name || ', \'''|| rule|| ''\')' as regex
                                    , 'invalid ' || column_name as msg
                            from {conn.database}.{conn.schema_}.seed_column_check"""

                with cnx.cursor() as cursor:
                    cur = cursor.execute(sql_cmd)
                    rule_list = pd.DataFrame(cur, columns=['COLUMN_NAME','REGEX', 'MSG'])
                    return rule_list

        def execute_update(target_table: str, column_names) -> None:
            """Run Update Statements for the columns dq_err_msg, _dq_st and _country_cd."""
            checks = determine_rules()

            with SnowflakeConnector.load(self._config.prefect_snowflake_block) as conn:
                cnx = conn.get_connection()

                #Update _dq_err_msg for all columns
                for i in range(0, len(checks)):
                    column = checks.iloc[i]['COLUMN_NAME'].lower()
                    if column.upper() in column_names.upper().split(";"):
                        test = checks.iloc[i]['REGEX']
                        msg = checks.iloc[i]['MSG']
                        sql_cmd = f"""update {conn.database}.{conn.schema_}.{target_table}
                                    set _dq_err_msg = '{msg}' || IFF(_dq_err_msg IS NULL, '', ' AND ' || _dq_err_msg) where not {test} and _dq_st is null;"""

                        with cnx.cursor() as cursor:
                            cur = cursor.execute(sql_cmd)
                            if cur:
                                self.logger.info("Successfully run DQ Checks for " + column)
                            else:
                                msg = (
                                    f"DQ Check for {column} was not running successfully."
                                    f"Please check Snowflake query history."
                                )
                                self.logger.error(msg)
                                raise Exception(msg)
                
                if "ARTICLE_REFERENCE_GROUP" in column_names.upper().split(";"):
                    sql_cmd = f"""update {conn.database}.{conn.schema_}.{target_table}
                                set _dq_st = case
                                    when _dq_err_msg is not null then 'ERROR'
                                    when article_reference_group = '0' then 'WARNING'
                                    else 'OK' end, 
                                _dq_err_msg = case 
                                    when article_reference_group = '0' and _dq_err_msg is null then 'ARTICLE_REFERENCE_GROUP:0' 
                                    else _dq_err_msg end, 
                                _country_cd = upper(left(_input_filename,2));"""
                else: 
                    sql_cmd = f"""update {conn.database}.{conn.schema_}.{target_table}
                                set _dq_st = case
                                    when _dq_err_msg is not null then 'ERROR'
                                    else 'OK' end, 
                                _country_cd = upper(left(_input_filename,2));"""

                
                with cnx.cursor() as cursor:
                    cur = cursor.execute(sql_cmd)

            self.logger.info(
                    (
                        f"Successfully run DQ Checks for "
                        f"Snowflake table {target_table}."
                    )
                )
        target_table = self._config.target_table
        execute_update(target_table, column_names)
