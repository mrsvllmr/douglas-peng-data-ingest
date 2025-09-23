import os
import sys
import platform
from sqlalchemy import and_
import pendulum
from typing import Any, Dict, List, Literal, Optional

import dlt
from dlt.destinations import snowflake
from dlt.common import pendulum
from dlt.sources.sql_database import sql_table
from dlt.pipeline import TPipeline

from prefect import flow, get_run_logger, task

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
sys.path.append(os.path.dirname(SCRIPT_DIR))
print("\n".join(sys.path))

from db2.config import Config

# required for local developments of internal Douglas colleagues, 
# as they have Windows computers
if platform.system() == "Windows":  
    user_name = os.getenv("USERNAME")
    dll_path = (
        f"C:/Users/adm.{user_name}/Repositories/Dbt/.venv/"
        "Lib/site-packages/clidriver/bin"
    )
    
    if os.path.exists(dll_path):
        os.add_dll_directory(dll_path)
    else:
        raise FileNotFoundError(
            "The required path needed for the DB2 connector does not exist:"
            f" {dll_path}\n"
            " Please adjust the path to your cli driver accordingly."
        )


@flow
def db2_to_snowflake(
    source_database: str,
    source_schema: str,
    source_table: str,
    primary_key: List[str],
    incremental_column: str,
    incremental_initial_value: str,
    optional_end_value_for_backfill: Optional[str],
    incremental_lag_value_in_days: Optional[int],
    filters: Optional[List[Dict[str, Any]]],
    target_database: str,
    target_schema: str,
    target_table: str,
    write_disposition: Literal["append", "replace", "merge"],
    schema_contract: Dict,
    refresh: Optional[Literal["drop_sources", "drop_resources", "drop_data"]],
    debug_mode: bool = False,
):
    """
    Transfers given DB2 tables/views to Snowflake.

    Args:
        source_database (str): DB2 database name, in our case `DWP`.
        source_schema (str): DB2 schema name.
        source_table (str): DB2 table/view name.
        primary_key (List[str]): Primary key columns of the given table/view.
        incremental_column (str): Column for computing which data have already
            been successfully loaded (incremental update).
        incremental_initial_value (date): Start date of the extraction.
        incremental_end_value (Optional[date]): End date of the extraction.
        incremental_lag_value_in_days (Optional[int]): Offset, e.g. to take into
            account days that have already been loaded, etc.
        filters (Optional[List[Dict[str, Any]]]): Option to define filters/where
            conditions to reduce the extracted data.
        target_database (str): Snowflake database name, in our case `STG_PRD`.
        target_schema (str): Snowflake schema name, in this case `DB2` as this
            is the source system.
        target_table (str): Snowflake table/view name.
        write_disposition (Literal["append", "replace", "merge"]): Mode in which
            the data is loaded.
        schema_contract (Dict): Modes that control automatic schema evolution
            handling.
        refresh (Literal["drop_sources", "drop_resources", "drop_data"]): Option
            to partially or fully reset sources before loading.
        debug_mode (bool, optional): Activating DEBUG mode. Defaults to False.

    Returns:
        None
    """


    config = Config(
        source_database=source_database,
        source_schema=source_schema,
        source_table=source_table,
        primary_key=primary_key,
        incremental_column=incremental_column,
        incremental_initial_value=incremental_initial_value,
        optional_end_value_for_backfill=optional_end_value_for_backfill,
        incremental_lag_value_in_days=incremental_lag_value_in_days,
        filters=filters,
        target_database=target_database,
        target_schema=target_schema,
        target_table=target_table,
        write_disposition=write_disposition,
        schema_contract=schema_contract,
        refresh=refresh,
        debug_mode=debug_mode,
    )

    config.log_defined_config

    pipeline = dlt.pipeline(
        pipeline_name=f"db2_to_snowflake__{config.target_table}",
        destination=snowflake(credentials=config.snowflake_connector),
        dataset_name=config.target_schema,
        progress="log",
        dev_mode=config.debug_mode,
    )

    # TODO Separate task currently superfluous. Retain for the time being, 
    # TODO as expansion to loop of resources may be necessary 
    # TODO depending on requirements
    transfer_db2_resource_to_snowflake(config, pipeline)
    
    return


@task(
    name="Transfer Data from DB2 to Snowflake",
    task_run_name="{config.target_table}",
)
def transfer_db2_resource_to_snowflake(
    config: Config,
    pipeline: TPipeline,
):
    """Extracs the data from DB2 and loads them into Snowflake by processing a 
    dlt resource in a corresponding pipeline. Depending on the input parameters, 
    the data can be processed in different loading modes 
    (append/merge/replace; incremental etc.). The required data can also be 
    restricted using filters.

    Args:
        config (Config): Configuration of the Prefect Flow execution to 
            extract data from DB2 to Snowflake.
        pipeline (TPipeline): Dlt connections that moves the data from source 
            to destination by processing dlt sources/resources.

    Returns:
        None
    """
    logger = get_run_logger()
    
    def apply_filters(query, table):
        """Filters the source data based on the defined filter columns, 
        operators and values.

        Args:
            query (sqlalchemy.sql-selectable.Select): Internal mapping of the 
                source data query 
            table (sqlalchemy.sql.schema.Table): Internal mapping of the 
                current table
            filters (list): List of filter conditions

        Returns:
            sqlalchemy.sql-selectable.Select: Returns the SQLAlchemy query 
            supplemented by where conditions.
        """
        # check if filters exists and if they all have None values
        if not config.filters or all(
            f['column'] is None 
            and f['operator'] is None 
            and f.get('value') is None
            for f in config.filters
        ):
            logger.info(
                "No filters provided. Your data will be transferred without" 
                " a where condition."
            )
            return query
        
        conditions = []

        for filter in config.filters:
            # Check if current filter only has None values
            if (
                filter['column'] is None 
                and filter['operator'] is None 
                and filter.get('value') is None
            ):
                continue  # Skip filters with None values only

            
            # Process valid (not None) filters
            if filter['column'] is not None:
                column = getattr(table.c, filter['column'].lower())
            else:
                continue  # Skip filters with None as column
            
            operator = filter['operator']
            value = filter.get('value')

            if operator == '=':
                conditions.append(column == value)
            elif operator == '>=':
                conditions.append(column >= value)
            elif operator == '<=':
                conditions.append(column <= value)
            elif operator == 'in':
                conditions.append(column.in_(value))
            elif operator == 'not in':
                conditions.append(column.notin_(value))

        if conditions:
            query = query.where(and_(*conditions))
        
        return query

    
    incremental = dlt.sources.incremental(
        config.incremental_column,
        initial_value=pendulum.parse(config.incremental_initial_value).date(),
        end_value=config.optional_end_value_for_backfill,
        primary_key=config.primary_key,
        row_order="desc",
        lag=config.incremental_lag_value_in_days,
    )

    db2_resource = sql_table(
        credentials=config.db2_connector,
        table=config.source_table,
        schema=config.source_schema,
        incremental=incremental,
        reflection_level="full_with_precision",
        defer_table_reflect=True,
        backend="sqlalchemy",  # TODO pyarrow backend should be tested
        chunk_size=30000,
        query_adapter_callback=apply_filters,
    )

    load_info = pipeline.run(
        data=db2_resource,
        credentials=config.snowflake_connector,
        table_name=config.target_table,
        write_disposition=config.write_disposition,
        primary_key=config.primary_key,
        schema_contract=config.schema_contract,
        refresh=config.refresh
    )

    if config.incremental_lag_value_in_days is None:
        config.incremental_lag_value_in_days = 0
    
    if config.optional_end_value_for_backfill is None:
        last_value_date = (
            db2_resource.state['incremental'][config.incremental_column]['last_value']
            .subtract(days=config.incremental_lag_value_in_days)
            .format('DD-MM-YYYY')
        )

        logger.info(
            "The data was loaded taking into account a retroactive offset of"
            f" {config.incremental_lag_value_in_days} days"
            f" for the period {last_value_date}"
            f" (previous last value - {config.incremental_lag_value_in_days})"
            f" to {pendulum.now('Europe/Paris').format('DD-MM-YYYY')}."
        )
        logger.info(load_info)
    else:
        logger.info(
            "The data was loaded for the period"
            f" {config.incremental_initial_value} to" 
            f" {config.optional_end_value_for_backfill}." 
            " This load had no influence on the pipeline state."
        )
        logger.info(load_info)
