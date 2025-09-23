# :simple-dbt: `dbt` Style Guide

## :grey_question: data build tool (dbt) – But why?

[`dbt`](https://github.com/dbt-labs/dbt-core), short for **data build tool**, is an open source project
for the management of data transformations in a data Warehouse – like **:simple-snowflake: Snowflake**.

Once the data is loaded into our [**:fontawesome-solid-warehouse: Data Warehouse**](../modelling/enterprise_data_model.md), dbt enables us to manage all data transformations, which are needed for analytics. In addition, dbt has integrated testing and documentation functions, so that we have a high degree of confidence in the data products we create.

The following links will give you an excellent overview of dbt:

- [What, exactly, is dbt?](https://www.getdbt.com/blog/what-exactly-is-dbt/)
- [What is dbt? | dbt Developer Hub](https://docs.getdbt.com/docs/introduction)
- [The Analytics Engineering Guide](https://www.getdbt.com/analytics-engineering/)

## :material-diamond-stone: Why is a Style Guide *important*?

In essence, *Analytics Engineering* is about, to help people, in creating better decisions together – *at scale*.
We have a limited cognitive capacity to make decisions.
As a cooperative social species, we also rely on systems and patterns
to optimize collaboration with others.

This combination of characteristics means that it is crucial for collaborative
projects to create **consistent** and **understandable** norms,
so that the limited capacity of the team can be used for
decision-making on unique and difficult problems, rather than on deciding where folders belong or
or how files should be named.

Building a great :simple-dbt: dbt project is inherently a
**collaborative endeavor**, bringing together expertise from all
departments to capture the goals and narratives of the entire organization.
For this reason, it is especially important to have a
deep and broad range of patterns to ensure that as many
people as possible are empowered to share their
particular expertise in a positive way, and to ensure that the project is
remains accessible and maintainable when
our strategic initiative grows.

In the creation of the following best practices, we have been strongly oriented on **best practices** of dbt, including:

- [How we structure our dbt projects?](https://docs.getdbt.com/guides/best-practices/how-we-structure/1-guide-overview)
- [Model naming conventions that give context](https://docs.getdbt.com/blog/stakeholder-friendly-model-names)
- [On the Importance of Naming](https://docs.getdbt.com/blog/on-the-importance-of-naming)

## :octicons-file-code-24: General guidelines

!!! success  "**Keep our [**:fontawesome-solid-warehouse: Data Warehouse**](../modelling/enterprise_data_model.md) tidy!**"

    There are **three interfaces** to the organizational *knowledge graph*,
    which we can use in dbt:

    * the [**DAG**](https://docs.getdbt.com/terms/dag),
    * the **files** and
    * the **folder structure** of our code base and the output to the warehouse.

    Therefore it is very important that we design this output **consciously**!

    Consider the schemas, tables, and views we create in the
    [**:fontawesome-solid-warehouse: Data Warehouse**] as part of the UX, in addition to
     the dashboards, ML, applications and other use cases you're targeting for the data.

     To achieve this, we need to make sure that our output is well named and grouped,
     and that models that are not intended for broad use are either not materialized or
     are integrated into specific areas with specific permissions.

- **Model names** should be as unique as possible and if possible, use whole words, e.g.
  `accounts` instead of `accts`.

- We always strive to limit the individual model files to about **100 lines of code** to
  increase readability. This ensures, that every member of the team who opens the data
  model can very quickly understand what it does  see how they can change or extend it.

- **Documenting** and **testing** new data models is part of the process of creating
  them. A new dbt model is not complete without testing and documentation.

- All [`ref()`](https://docs.getdbt.com/reference/dbt-jinja-functions/ref) statements
  should be placed in [CTEs](https://learnsql.com/blog/what-is-common-table-expression/)
  at the beginning of the file.

    - This does not mean, that all CTEs which have a [`ref()`](https://docs.getdbt.com/reference/dbt-jinja-functions/ref),
      by definition are `SELECT *`. If this makes sense for the model it is alright to add
      additional modification in a CTE by `ref()`.

- If you want to offload complex [**:fontawesome-regular-file-code: SQL**](sql.md) into
  a separate model, you should definitely do so in order to [*DRY*](https://de.wikipedia.org/wiki/Don%E2%80%99t_repeat_yourself)
  and do it understandable. The configuration setting `materalized='ephemeral'` is an
  option that allows the model to be essentially treated like a CTE.

### Model configuration

There are several ways to provide configuration definitions for models. The dbt documentation for the
[configuration](https://docs.getdbt.com/reference/model-configs) of models offers
a brief explanation of the options for configuring of models.

#### Standard model configs

- The default materialization is `view`
- Configs should be applied in as **few places** as possible:
  - If **< 50%** of the models in a directory need the same configuration, then
    configure the individual models **inline**.
  - If **>= 50%** of the models in a directory need the same configuration, you should
    definitely set a default in [`dbt_project.yml`](https://docs.getdbt.com/reference/dbt_project.yml),
    but always consider whether this setting is a reasonable default for all new models
    in the directory.
- The default [`on_schema_change`](https://docs.getdbt.com/docs/build/incremental-models#what-if-the-columns-of-my-incremental-model-change)
  setting for our [`incremental`](https://docs.getdbt.com/docs/build/incremental-models-overview)
  models is set to `fail` and thus triggers an **error** message when the source and target
  schemas diverge.

    We have deliberately chosen this default `on_schema_change` setting so that we are
    **explicitly** alerted to any errors during the development process and deployment.

    !!! tip "Set `--full-refresh` for CI checks"

        None of the `on_schema_change` behaviors **backfill values** in old records for
        newly added columns. If you need to populate those values, we recommend running
        manual updates, or triggering a `--full-refresh`

        👀 [**Have a look**](../devops/ci_cd.md#set---full-refresh-flag-for-dbt-run) in
        how to set `--full-refresh` flag for `dbt run` for CI checks if there are errors
        like these:

        ```
          The source and target schemas on this incremental model are out of sync!

            They can be reconciled in several ways:
            - set the `on_schema_change` config to either append_new_columns or sync_all_columns, depending on your situation.
            - Re-run the incremental model with `full_refresh: True` to update the target schema.
            - update the schema manually and re-run the process.

          Additional troubleshooting context:
            Source columns not in target: [SnowflakeColumn(column='OC.CHECKOUT_NO::NUMBER(4, 0)', dtype='NUMBER', char_size=None, numeric_precision=4, numeric_scale=0)]
            Target columns not in source: [SnowflakeColumn(column='CARDTYP', dtype='VARCHAR', char_size=16777216, numeric_precision=None, numeric_scale=None), SnowflakeColumn(column='CHECKOUT_NO', dtype='NUMBER', char_size=None, numeric_precision=4, numeric_scale=0)]
            New column types: []
        ```

### Generation of database and schema names

In dbt it is possible to create **user-defined database** and **schema names**. This is
used extensively in our project to control, where a model is materialized, and it
changes depending on the production or development use cases.

For example while developing all tables generated during a [`dbt run`](https://docs.getdbt.com/reference/commands/run)
operation are placed into the developer's schema, regardless of any configurations
specified in [`dbt_project.yml`](https://docs.getdbt.com/reference/dbt_project.yml) or
other dbt [configuration file](https://docs.getdbt.com/reference/configs-and-properties).

We opted for this workflow to simplify the development process. By having all tables in
a single schema, developers can more easily access, inspect, and validate their data
without needing to navigate across multiple databases or schemas.

!!! info "How do we change the way `dbt` generates schema/database relation?"

    **:simple-dbt: dbt** uses two default macros called [`generate_schema_name()`](https://docs.getdbt.com/docs/build/custom-schemas#how-does-dbt-generate-a-models-schema-name) and [`generate_database_name()`](https://docs.getdbt.com/docs/build/custom-databases#generate_database_name) to determine the name of the schema/database that a model should be built in.

    We adapted these [`macro`](https://docs.getdbt.com/docs/build/jinja-macros) like this:

    ```sql
    {% macro generate_schema_name(custom_schema_name, node) -%}

        {%- if target.name in ['qa', 'prd'] -%}

            {%- if custom_schema_name is none -%}
                {{ target.schema | trim }}

            {%- else -%}
                {{ custom_schema_name | trim }}

            {%- endif -%}

        {%- elif target.name in ['dev', 'pr', 'preprd'] -%}
            {{ target.schema | trim }}

        {%- else -%}
            {{ exceptions.raise_compiler_error("Invalid `target.name`. Got: " ~ target.name) }}

        {%- endif -%}

    {%- endmacro %}
    ```

    Please have a look into our **:material-microsoft-azure-devops: Repo** for
    [`generate_schema_name.sql`](https://dev.azure.com/dglecom/DataHub/_git/Dbt?version=GBprod&path=/macros/generate_schema_name.sql)
    and [`get_database_name.sql`](https://dev.azure.com/dglecom/DataHub/_git/Dbt?version=GBprod&path=/macros/generate_database_name.sql)

### Macros
- File name must match the [`macro()`](https://docs.getdbt.com/docs/build/jinja-macros#macros)
  name
- Macros and their [`properties`](https://docs.getdbt.com/reference/macro-properties)
  should be documented either in the `macros.yml` file or in a `macros.md` file, if the
  descriptions are long.
- Use the `arguments` property in `macros.yml` to describe the input variables.

### Tags

[Tags](https://docs.getdbt.com/reference/resource-configs/tags) in dbt are a way to
identify different parts of a project. These tags can then be used when selecting the
model sets, snapshots or seeds to be executed.

Tags can be added in YAML files or in the configuration settings
of any model. In the `dbt_project.yml` file you can find several examples of tag usage.

Note that tags applied at any level,
do not apply to tests. Tags for tests must be created explicitly for each test in the
in the `schema.yml` file.

## :material-file-document-edit-outline: Documentation

Good documentation for our dbt models will help downstream consumers (and our
future-selfs) discover and understand the datasets we curate (for them). So it's good
practice to describe tables and its columns using [**:simple-dbt: dbt's way of documenting**](https://docs.getdbt.com/docs/build/documentation)
things using [`{% docs %}`](https://docs.getdbt.com/docs/build/documentation#using-docs-blocks)
blocks or the [`description:`](https://docs.getdbt.com/docs/build/documentation#adding-descriptions-to-your-project)
key in our `__models.yml` files.

In principle, the **semantic meaning** of a description for two columns with the same
name has to be identical if the exact same description is used - this is validated in
:simple-precommit: [`dbt-checkpoint`](https://github.com/dbt-checkpoint/dbt-checkpoint/tree/main)
CI check [`check-column-desc-are-same`](https://github.com/dbt-checkpoint/dbt-checkpoint/blob/main/HOOKS.md#check-model-columns-have-desc).

!!! example "Same descriptions for the same column names. 🚩"

    It may be the case that there is a column called `country_code` in various dbt
    models.

    In terms of content, a description such as ‘*This is a country code*’ may be
    appropriate and could therefore be used several times in the project with one
    [`{% docs %}`](https://docs.getdbt.com/docs/build/documentation#using-docs-blocks)
    block.

    However, if the content of the descriptions of individual columns **differs** between
    different tables, the description should also reflect this accordingly, e.g. ‘*This
    is a country code according to ISO-3166-1*’ or ‘*This is a country code for SAP.*’

    Ultimately, this may well mean that the column name in the respective table **has to
    be changed.**

The file [`_project__docs.md`](https://dev.azure.com/dglecom/DataHub/_git/Dbt?version=GBprod&path=/models/_project__docs.md)
in the `/models` folder should be used for **generally valid** documentation for reuse
within [`{% docs %}`](https://docs.getdbt.com/docs/build/documentation#using-docs-blocks)
blocks. Using entries from this file may indicate that your description is not explicit
enough - **be careful with its use**. 👀

## Specific warehouse configuration
### Warehouse TRANSFORMER_PR_BOOST
When creating a pull request (PR) there are quite some checks that are running, that check the changes made according to our defined standards. For these checks to run, a warehouse is being used. This is per default the warehouse TRANSFORMER_PR. 

However there are cases (i.e. running python code) when the RAM of this warehouse is less than the models needs to run without throwing an out-of-memory exception. For this specific reason we created TRASFORMER_PR_BOOST. This is a Snowpark-optimized warehouse that has more memory. In order to use it, you need to configure this warehouse directly in your model and thus override the default configuratin that uses TRANSFORMER_PR. How to do this? Follow the instructions [**here**](https://docs.getdbt.com/reference/resource-configs/snowflake-configs#configuring-virtual-warehouses).

```sh title="For instance by using this in your model:"
{{
  config(
    materialized='table',
    snowflake_warehouse='TRANSFORMER_PR_BOOST'
  )
}}
```
