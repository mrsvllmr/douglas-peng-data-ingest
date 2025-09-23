# FTP Connector

This connector was implemented to transfer data from FTP to Snowflake.

This documentation provides a brief overview of how to use the connector. It does not explain the code in detail (this is commented within the Python files).

## Components/Usage

The connector consists of a `Config(BaseModel)` class that configures the respective Python flow, i.e. the source, the destination and the load date. More precisely, these input parameters are defined in the corresponding `prefect_%.yaml` file in the associated deployment and are read into the `Config(BaseModel)` instance from there. 

Typically, the `updated_at_column_name` column from the configuration is used to check what the last successfully processed date is for the specific feed in Snowflake, so that only new feeds are extracted. If both the start and end dates were explicitly specified in the configuration, this period is (re)loaded.

!!! tip "Steps to transfer another table/view from FTP to Snowflake"

    To transfer additional files to Snowflake, you only need to configure another deployment accordingly. The parameters are as follows (grouped by use case for better understanding, the order within the class is different):

### Deployment/Prefect Flow Configuration

#### Source
- `relevant_country (str)`: Source destination, choose one from IT (Italy), ES (Spain) OR BOTH (both countries)
- `feed_name (str)`: Source folder to load files from (inbound/`feed_name`)

#### Target
- `target_database (str)`: Snowflake database name, in our case `STG_PRD`
- `target_schema (str)`: Snowflake schema name, in this case `NICC` as this is the already existing schema for all FTP tables/views
- `target_table (str)`: Snowflake table/view name
Please note target_database and target_schema are configured in the Snowflake Connection.

#### Incremental run configuration
Note that these parameters are relevant if the processing is to be incremental. The Process computes the individual dates to extract from provided configuration input for this Prefect Flow execution.

- `start_date (date):` Start date to load data from (relevant for the initial run to reduce the data volume or to (re)loaded a period)
- `updated_at_column_name (str)`: Column name to extract last successfully processed date from. 

#### Backfill
Note that if you define this parameter, a backfill takes place for the period between start_date and end_date. Any incremental loading that may have been defined is thus deliberately overridden. This parameter is therefore intended for one-off tasks.

- `end_date (Optional [date]):` End date of the extraction (is optional, if set a specified period is (re)loaded)


## Example deployment configuration in the `prefect_%.yaml`:

```yaml
  #########################################
  #                                       #
  #                FTP DATA               #
  #                                       #
  #########################################

  - name: ftp_to_snowflake
    version: 0.0.1
    tags:
      - "{{ $EXECUTION_ENV }}"
    description: Copy FTP data to Snowflake
    entrypoint: prefect\connectors\ftp\main.py:copy_ftp_datafeeds
    parameters:
      <<: *ftp_parameters
      relevant_country: BOTH
      feed_name: local_article_masterdata
      start_date: 2025-01-01
      target_table: ftp_local_article_masterdata
      updated_at_column_name: _inserted_at
    work_pool: *docker_work_pool
```
