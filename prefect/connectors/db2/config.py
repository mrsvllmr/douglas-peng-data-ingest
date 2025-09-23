from typing import Literal, Optional, List, Any, Dict
from typing_extensions import Self
from prefect import get_run_logger
from prefect_sqlalchemy import SqlAlchemyConnector
from prefect_snowflake.database import SnowflakeConnector

from pydantic import BaseModel, model_validator


class Config(BaseModel):
    """Configuration of the Prefect Flow execution to extract data from DB2 
    to Snowflake.
    """

    source_database: str
    source_schema: str
    source_table: str
    primary_key: List[str]
    incremental_column: str
    incremental_initial_value: str
    optional_end_value_for_backfill: Optional[str]
    incremental_lag_value_in_days: Optional[int]
    filters: Optional[List[Dict[str, Any]]]
    target_database: str
    target_schema: str
    target_table: str
    write_disposition: Literal["append", "replace", "merge"]
    schema_contract: Dict
    refresh: Optional[Literal["drop_sources", "drop_resources", "drop_data"]]
    debug_mode: bool

    @model_validator(mode="after")
    def check_write_disposition(self) -> Self:  # TODO exception handling
        """This function checks the defined input parameters with regard to 
        their meaningful combinability and provides the user with 
        corresponding feedback. 

        Raises:
            ValueError: In the event of nonsensical parameter combinations.

        Returns:
            Self: Config class instance.  # TODO exception handling
        """
        write_disposition = self.write_disposition
        primary_key = self.primary_key
        incremental_column = self.incremental_column
        incremental_initial_value = self.incremental_initial_value
        incremental_lag_value_in_days = self.incremental_lag_value_in_days
        optional_end_value_for_backfill = self.optional_end_value_for_backfill

        if write_disposition=="merge":
            if (primary_key is None or incremental_column is None):
                raise ValueError(
                    (
                        "You've configured a `merge` write disposition, but"
                        " `primary_key` and/or `incremental_column` are None."
                        " Please provide a value for both of them."
                    )
                )

            if (optional_end_value_for_backfill is not None):
                raise ValueError(
                    (
                        "You've configured a `merge` write disposition, but"
                        " additionally set a `optional_end_value_for_backfill`."
                        " This will override the incremental logic and leads to" 
                        " a full refresh. Please provide only one of them."
                    )
                )
            
        if write_disposition=="replace":
            if (
                primary_key is not None 
                or incremental_column is not None 
                or incremental_initial_value is not None 
                or incremental_lag_value_in_days is not None#
            ):
                raise ValueError(
                    (
                        "You've configured a `replace` write disposition, but"
                        " additionally set incremental parameters."
                        " Please check your inputs and provide parameters for"
                        " either `merge` or `replace` only."
                    )
                )
            
        else:
            return self

    @property
    def db2_connector(self) -> str:    
        db2_connector = SqlAlchemyConnector.load('db2-connector')
        db2_drivername = db2_connector.connection_info.driver
        db2_username = db2_connector.connection_info.username
        db2_password = db2_connector.connection_info.password._secret_value
        db2_host = db2_connector.connection_info.host
        db2_port = db2_connector.connection_info.port
        db2_database = db2_connector.connection_info.database

        return (
            f"{db2_drivername}://{db2_username}:{db2_password}@"
            f"{db2_host}:{db2_port}/{db2_database}"
        )

    @property
    def snowflake_connector(self) -> str:
        if self.target_database.lower() == 'stg_prd':
            snowflake_conn = SnowflakeConnector.load('snowflake-db2-connector-prd')
        else:
            snowflake_conn = SnowflakeConnector.load('snowflake-db2-connector-qa')
            
        snowflake_username = snowflake_conn.credentials.user
        snowflake_password = snowflake_conn.credentials.password._secret_value
        snowflake_host = snowflake_conn.credentials.account
        snowflake_database = snowflake_conn.database
        snowflake_warehouse = snowflake_conn.warehouse
        snowflake_role = snowflake_conn.credentials.role

        return (
            f"snowflake://{snowflake_username}:{snowflake_password}@"
            f"{snowflake_host}/{snowflake_database}"
            f"?warehouse={snowflake_warehouse}&role={snowflake_role}"
        )

    @property
    def log_defined_config(self) -> None:
        logger = get_run_logger()
        logger.info(
            "Starting data transfer from DB2 source"
            f" {self.source_database}.{self.source_schema}.{self.source_table}" 
            " to Snowflake target" 
            f" {self.target_database}.{self.target_schema}.{self.target_table}."
        )

        if self.refresh is not None:
            logger.info(
                f"You've set `refresh={self.refresh}`, so at least parts of" 
                " your sources will be reset."
            )

        match self.write_disposition:
            case "append":
                logger.info(
                    "Selected data will be appended to your target table."
                )
            case "merge":
                logger.info(
                    "Selected data will be merged based on the primary key"
                    f" {self.primary_key}."
                )
            case "replace":
                logger.info(
                    "Selected data will replace the target table."
                )

        if self.optional_end_value_for_backfill is not None:
            logger.info(
                "Data will be backfilled between" 
                f" {self.incremental_initial_value} and"
                f" {self.optional_end_value_for_backfill}." 
                "This will not update the pipeline state."
            )
        elif self.incremental_column is not None:
            logger.info(
                "Data will be processed incrementally based on"
                f" {self.incremental_column}, the current last value"
                f" and primary key {self.primary_key}."
            )
