# DB2 Connector

This connector was implemented to transfer data from DB2 to Snowflake. It is based on the [dlt](https://dlthub.com/docs/intro) library, which is aimed at Python-based data teams and simplifies the process and makes it scalable.

This documentation provides a brief overview of how to use the connector. It does not replace the documentation of the library used, nor does it explain the code in detail (this is commented within the Python files).

## Components/Usage

The connector consists of a `Config(BaseModel)` class that configures the respective Python flow, i.e. the source, the destination, the load mode and any filters are defined here. More precisely, these input parameters are defined in the corresponding `prefect_%.yaml` file in the associated deployment and are read into the `Config(BaseModel)` instance from there. 

!!! tip "Steps to transfer another table/view from DB2 to Snowflake"

    To transfer additional DB2 tables/views to Snowflake, you only need to configure another deployment accordingly. The parameters are as follows (grouped by use case for better understanding, the order within the class is different):

### Deployment/Prefect Flow Configuration

#### Source
- `source_database (str)`: DB2 database name, in our case `DWP`
- `source_schema (str)`: DB2 schema name
- `source_table (str)`: DB2 table/view name

#### Target
- `target_database (str)`: Snowflake database name, in our case `STG_PRD`
- `target_schema (str)`: Snowflake schema name, in this case `DWH` as this is the already exisiting schema for all `DB2` tables/views
- `target_table (str)`: Snowflake table/view name

#### Filter
- `filters Optional[List[Dict[str, Any]]]`: Option to define filters/where conditions to reduce the extracted data

All classic filter options (`=`, `>=`, `<=`, `in`, `not in`) are supported. Examples for each filter type definition can be found below:

```yaml
filters:
  - column: umsatztag
    operator: "="  # same for ">=" and "<="
    values: "2024-11-01"
  - column: country_nr
    operator: "in"  # note that “in” expects a list; same for "not in"
    values: [3, 225]
```

#### Load/Processing mode
- `write_disposition (Literal['append', 'replace', 'merge'])`: Mode in which the data is loaded
- `schema_contract (Dict)`: Modes that control automatic schema evolution handling, in our case defined as follows:
```json
{
    "tables": "evolve",  # no constraints on table schema changes (new tables may be created)
    "columns": "evolve",  # no constraints on column schema changes (new column may be appended to existing tables)
    "data_type": "freeze"  # constraint on data type changes - raise an exception if incoming data type does not match the existing schema
}
```
- `refresh (Literal['drop_sources', 'drop_resources', 'drop_data'])`: Option to partially or fully reset sources before loading. Enables a full refresh of `append` or `merge` resources. The following options are available:
    - `drop_data`: Deletes all data and the resource status for all processed resources. The schema is not changed.
    - `drop_resources`: Deletes tables and resource status for all processed resources. The status of the source level is not changed. (Note: Schema history is deleted)
    - `drop_sources`: Deletes the tables and the status of the sources and resources for all sources that are currently being processed in the Run or Extract methods of the pipeline. (Note: The schema history is deleted)

- `debug_mode (bool, optional)`: Activates the dlt `dev_mode`, which is useful while developing and testing new pipelines as it creates datetime-based suffix to the schema in the destination.

#### Incremental run configuration

Note that these parameters are relevant if you have chosen `write_disposition = “merge”` and the processing is to be incremental.

- `primary_key (List[str])`: Primary key columns of the given table/view
- `incremental_column (str)`: Column for computing which data have already been successfully loaded
- `incremental_initial_value (date)`: Start date of the extraction (relevant for the initial run to reduce the data volume)
- `incremental_lag_value_in_days (Optional[int])`: Optional offset to take into account days that have already been loaded

#### Backfill

Note that if you define this parameter, a backfill takes place for the period between `incremental_initial_value` and `incremental_end_value`. Any incremental loading that may have been defined is thus deliberately overridden. This parameter is therefore intended for one-off tasks and will not affect the pipeline state (which contains, among other things, the last processed value etc.).

- `incremental_end_value (Optional[date])`: End date of the extraction


Note that the parameters `source_database`, `target_database`, `target_schema` and `debug_mode` are currently defined across deployments, as they are independent of a specific table/view. These are defined in the upper part of the `prefect_%.yaml` file. When another pipeline is added, these are used automatically.


## Example deployment configuration in the `prefect_%.yaml`:

```yaml
  #########################################
  #                                       #
  #                DB2 DATA               #
  #                                       #
  #########################################

  - name: db2_to_snowflake
    version: 0.0.1
    tags:
      - "{{ $EXECUTION_ENV }}"
    description: Copy DB2 data to Snowflake
    entrypoint: prefect/connectors/db2/main.py:db2_to_snowflake
    parameters:
      <<: *db2_parameters
      source_schema: n_pdm_bon
      source_table: view_orderinvoice_agg_for_snowflake
      primary_key: ["store_id", "sales_dt"]
      incremental_column: sales_dt
      incremental_initial_value: "2018-10-01"
      optional_end_value_for_backfill:
      incremental_lag_value_in_days: 7
      filters:
        - column: umsatztag
            operator: "="
            values: "2024-11-01"
        - column: country_nr
            operator: "in"
            values: [3, 225]
      target_table: view_orderinvoice_agg_for_snowflake
      write_disposition: merge
      schema_contract: {"tables": "evolve", "columns": "evolve", "data_type": "freeze"}
      refresh:
    work_pool: *docker_work_pool
    schedules: *db2_schedules
```
