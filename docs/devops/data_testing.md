# Data Testing

!!! note "Work in progress"

    We are currently in the **evaluation phase** of our testing strategy. This means that we have developed and applied a concept, which will be further optimized and, if necessary, extended by additional tests in the coming weeks.

To ensure the quality of our [**Enterprise Data Model (EDM) :material-compass-rose:**](../modelling/enterprise_data_model.md), we test our models after each update. The tests check the models for errors and anomalies and thus give us the opportunity to identify and proactively correct the errors directly after the update.

## Testing and Strategy

The models are tested and documented in a `schema.yml` file located in the same [**data build tool :simple-dbt:**](https://portal.data.douglas.cloud/platform/dbt/what_is_dbt.html) directory as the models. Our testing strategy currently consists of four main elements:

### dbt tests

Within dbt there are already a few [**standard tests**](https://docs.getdbt.com/docs/build/tests), of which we mainly use two tests for our models.

- `relationships`: this test checks if a `JOIN` between the source table and another table is possible for all rows. Thus we can make sure that the relationship between _dimension_ and _fact_ tables works as expected.

- `accepted_values`: for columns with low cardinality we check if the data matches an expected list of values. If this test fails, there are new values in the column that are not accepted.

These tests are executed via the [`dbt test`](https://docs.getdbt.com/reference/commands/test) command.

### dbt-expectations

The [**data build tool :simple-dbt:**](https://portal.data.douglas.cloud/platform/dbt/what_is_dbt.html) tests already provide some standard tests, but are not sufficient for our testing strategy. That is why we also use the package [dbt-expectations](https://github.com/calogica/dbt-expectations) :simple-github:. This package offers some more tests, of which we mainly use the following tests:

- `expect_column_values_to_not_be_null`: Checks that there are no `NULL` values in the column. This test is assigned for **every column** in our [**Enterprise Data Model (EDM) :material-compass-rose:**](../modelling/enterprise_data_model.md). Exception are a few date columns when there is actually no date entry (e.g. a refund date).
- `expect_column_values_to_be_unique`: Checks whether the entries in the column are **unique**. This test is performed for all primary keys.
- `expect_column_values_to_be_of_type`: Checks if the column corresponds to the **expected data type**. We use this test for every column in our [Enterprise Data Model](../modelling/enterprise_data_model.md) to identify schema changes.
- `expect_column_to_exist`: Checks if the column in the **table actually exists**. We use this test for every column in our [Enterprise Data Model](../modelling/enterprise_data_model.md) to identify schema changes.
- `expect_table_column_count_to_equal`: Checks if a table has the **expected number of columns**. We use this test for every table in our [Enterprise Data Model](../modelling/enterprise_data_model.md) to identify schema changes.
- `expression_is_true`: Checks if a **given SQL expression is true**. Used for selected columns to check the quality more precisely. For example, this test can be used to check if a date column has values between a specific start and end date.
- `expect_column_values_to_be_between`: Checks if the values of a column are **between a defined minimum and maximum**. This way, unexpected outliers in the data can be identified.
- `expect_compound_columns_to_be_unique`: Checks if the combination of values from several columns is **unique**.
- `expect_column_pair_values_A_to_be_greater_than_B`: Checks if the values of one column are always greater than (or equal to) the values of another column. This test is used, for example, to check whether the calculated gross values are always less than or equal to the net values.

These tests are executed via the [`dbt test`](https://docs.getdbt.com/reference/commands/test) command.

### dbt freshness

These tests are applied to all our [**source models**](../modelling/stg.md), for which we expect new data every day. A [`loaded_at_field`](https://docs.getdbt.com/docs/deploy/source-freshness) in the models is used to check daily whether the table contains entries that are less than 24 hours old. If this is not the case, no current data can be present and an error is issued.

With these tests we can ensure that errors in our data integration pipelines are noticed directly and we can correct these errors as soon as possible.

These tests are executed via the [`dbt source freshness`](https://docs.getdbt.com/docs/deploy/source-freshness) command.

### Elementary Data

In addition to the [`dbt test`](https://docs.getdbt.com/reference/commands/test), we use the data observation tool [**Elementary Data**](https://docs.elementary-data.com/oss/oss-introduction). This tool visualizes the daily test results in a [**descriptive report**](https://witty-pond-03a16a603-qa.westeurope.5.azurestaticapps.net/#/report/dashboard) to make the quality of our data _transparently available to everyone_.

In addition to the quality report, Elementary also provides other tests to detect anomalies in the models. We currently use the tests to detect `Volume Anomalies`, `Freshness Anomalies` and `Column Anomalies`. Details can be found in our [**Elementary documentation**](https://docs.elementary-data.com/data-tests/anomaly-detection-configuration/anomaly-params).

These tests are executed via the [`dbt test`](https://docs.getdbt.com/reference/commands/test) command. The results are loaded into tables of the `elementary` schema. The [**Elementary Report**](https://witty-pond-03a16a603-qa.westeurope.5.azurestaticapps.net/#/report/dashboard) is created from these tables.

!!! warning "Depending on the browser, the X-axis may not display the date correctly, showing 'Invalid Date' instead of the actual date. This issue has been observed in Safari and Firefox, while Chrome functions as expected. This issue has been reported to the Elementary development team."

## Columns for table validation

- All tables within the project should have the following audit columns:

  - `revision_number` - this is a manually incremented number analogous to [Semantic Versioning 2.0.0](https://semver.org/lang/de/),
        representing a logical change in the model.

  - `created_by` - this is a GitHub user ID.

  - `updated_by` - this is a GitHub user ID.

  - `model_created_at` (_timestamp_) - this is a static value indicating when the model was created.

  - `model_updated_at` (_timestamp_) - this is the time when the model was last updated by someone.

  - `dbt_created_at` (_timestamp_) - this value is filled in by dbt when the table was created.

  - `dbt_updated_at` (_timestamp_) - this is the date when the data was last loaded. For most models this is the same as `dbt_created_at`, except for incremental models.

!!! example "For this we use the macro `dbt_audit` – [GitLab dbt Docs](https://gitlab-data.gitlab.io/analytics/#!/macro/macro.gitlab_snowflake.dbt_audit)"

![images](./assets/dbt_test.png)

## Data-diff

Data-diff is an open source tool that can be used to detect differences between any two tables.
In particular, the dbt integration of data-diff allows for a simple testing process:

[Development Testing: Open Source | Datafold](https://docs.datafold.com/development_testing/open_source)

Installation with:

``` bash linenums="1"
pip install data-diff
```

afterwards, the tables to be compared must be defined in `dbt_project.yml`,
here for example the comparison with Dev:

``` yaml title="dbt_project.yml" linenums="1"
vars:
 data_diff:
   prod_database: dev
   prod_schema: development
   custom_schemas: False
```

data-diff requires that all tested tables have marked primary keys:

``` yaml title="_&#x3C;data-source&#x3E;_models.yml" linenums="1"
columns:
  - name: dim__addresses__sk
    description: Primary key uniquely identifying an address which is used to link the dimension to a fact table.
    tags:
      - primary-key
```

Now data-diff can be executed after a dbt run and tests all changed models:

``` bash linenums="1"
# as one command
dbt run --select <MODEL> && data-diff --dbt

# or as separate commands
dbt run --select <MODEL>
data-diff --dbt
```

!!! note "In the context of current performance, comparisons of small changes related to a few tables require 10 minutes or more."
