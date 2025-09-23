# Enterprise Data Model

## 👀 Background

The Enterprise Dimensional Model (EDM) is the central data model of the Douglas Group. It is developed to ensure the highest level of reliability and quality for reports and analyses.
The data model follows the **[Kimball](https://www.kimballgroup.com/data-warehouse-business-intelligence-resources/kimball-techniques/dimensional-modeling-techniques/)**
technique, including a [bus matrix](https://www.kimballgroup.com/data-warehouse-business-intelligence-resources/kimball-techniques/kimball-data-warehouse-bus-architecture/)
and an [entity relationship diagram](https://en.wikipedia.org/wiki/Entity%E2%80%93relationship_model)
Dimensional Modeling is the third step of our overarching Data Development Approach - after requirements definition and UI wireframing. This approach allows us to consistently create new high-value data solutions. The EDM is housed in our Snowflake Lakehouse and is built using dbt.

!!! info

    In addition, it is our goal that in the future not only
    [Welcome](https://portal.data.douglas.cloud/blog/2023/07/19/introducing-our-new-data-insights-platform-portal.html)
    will contribute to the
    [Enterprise Data Model](https://portal.data.douglas.cloud/platform/enterprise_data_model.html)
    , but that also other departments within the Douglas Group will contribute to the overall model.
    For this, however, it is necessary that we set guidelines so that colleagues from other departments know which development guidelines we follow.

### Primary Dimensional Modeling Artifacts

- The Enterprise Bus Matrix combines all of our fact and dimension tables into one easy-to-use table and is modeled after the
    [Kimball-Bus-Matrix](https://www.kimballgroup.com/data-warehouse-business-intelligence-resources/kimball-techniques/kimball-data-warehouse-bus-architecture/)
- The Enterprise Entity Relationship Diagram presents a unified view of fact and dimension tables at the entity level.
- The [dimensional modeling development process](#modeling-process) contains our modeling standards, including naming conventions.

### dbt documentation (`dbt docs generate`)

- The current :simple-dbt: documentation of the productive branch `prod` can be viewed at **[this link](https://blue-plant-043239703.5.azurestaticapps.net/)**.
- The current :simple-dbt: documentation of the quality assurance branch `qa` can be viewed at **[this link](https://blue-plant-043239703-qa.westeurope.5.azurestaticapps.net)**.

## 🤨 What is dimensional modeling?

Dimensional modeling is part of the [Dimensional Lifecycle methodology](https://www.kimballgroup.com/data-warehouse-business-intelligence-resources/kimball-techniques/dw-bi-lifecycle-method/),
developed by Ralph Kimball, which includes a set of methods, techniques, and concepts for designing data warehouses - or *lakehouses* in our case.

Dimensional modeling is a modeling technique in which data is
divided into "facts" and "dimensions" to organize and describe objects in the data warehouse or lakehouse.
The result is a provisioning layer in which the data is cleansed and organized
so that it can be more easily accessed by end users in the business.

!!! example

    A detailed explanation including an example project for dimensional modeling can be found at the following link:
    [Building a Kimball dimensional model with dbt | dbt Developer Blog](https://docs.getdbt.com/blog/kimball-dimensional-model)

    **We recommend this article to any newcomer as an introduction to this modeling technique.**

<div style="text-align: center">
<img src="/assets/images/enterprise_data_model/star_schema.png" width="400" />
<p><i>&#11088 Facts and dimensions in a star schema</i></p>
 </div>

By breaking down data into clearly defined and organized structures,
users can better understand what the data is semantically,
what it is used for, and how it can be linked to new or additional data.
Ultimately, the use of dimensional modeling helps create an understandable model layer that can be represented in a business intelligence (BI) tool.

!!! note "The significant importance of star schema modeling for Power BI can be seen here:  [Understand star schema and the importance for Power BI - Power BI](https://learn.microsoft.com/en-us/power-bi/guidance/star-schema)"

Dimensional modeling is *business process oriented* and can mostly be built up in four steps:

1. Select the business process, e.g. the monthly turnover

2. Declare the granularity, e.g. monthly sales *per customer*.

3. Identify the dimensions, e.g. *product, country*

4. Identify the fact, e.g. *net sales*.

!!! example "An extensive library of dimensional modeling technique concepts can be found here: [Dimensional Modeling Techniques - Kimball Group](https://www.kimballgroup.com/data-warehouse-business-intelligence-resources/kimball-techniques/dimensional-modeling-techniques/)"

### Fact and dimension tables

Dimensional modeling always uses the concepts of so-called
**facts** ("measurand", `fact`) and **dimensions** ("context", `dim`).
Facts are usually (**but not always**) numerical values that can be aggregated.
Dimensions, on the other hand, are groups of hierarchies and descriptions that define the facts.

> Under the link [Dimensional modeling | dbt Developer Hub](https://docs.getdbt.com/terms/dimensional-modeling#facts-vs-dimensions)
> you will find a 15-minute crash course on dimensional modeling as well as facts and dimensions,
> which we highly recommend to get an insight into the basic concepts.

In the simplest variant, the fact table is a central table
that is linked to the dimension tables via foreign keys,
creating a star schema. Star schemas with dimension tables linked to other dimension tables
are called snowflake schemas. Schemas with multiple fact tables, on the other hand, are called galaxies.

### Why is the use of dimensional modeling worthwhile?

- 💚 There are different variants of dimensional modeling, but the basic overall concept is **industry standard** and has been used successfully for decades.

- 💚 The `fact` and `dim` structures result in easily understandable and appropriately accessible data that can be handled by non-technical non-technical business teams.

- 💚 Dimensional modeling supports the **central implementation of business logic** and its consistent definitions
    for all business users, e.g. a single source of truth for the definition of what "a customer" or "a product means exactly in the Douglas context.

- 💚 The design supports "***plug-and-play***" of new topic areas and the model becomes more powerful as more dimensions are added.

## ⚔️ Enterprise Dimensional Model Governance

!!! tip "🧹KEEP OUR WAREHOUSE TIDY!"

    There are three interfaces to the organizational knowledge graph that we can use in dbt:
    the [DAG](https://docs.getdbt.com/terms/dag), the files and folder structure of our code base, and the output to the warehouse.
    Therefore, it is very important that we design this output consciously!

    Consider the schemas, tables, and views we create in the warehouse as part of the UX,
    in addition to the dashboards, ML, apps, and other use cases you target for the data.
    To achieve this, we need to ensure that our output is well named and grouped, and that models
    that are not intended for broad use are either not materialized or integrated into specific areas with specific permissions.

### Modeling process

The following steps describe the development of a new component within the [Enterprise Data Model](#):

1. Extend the dimension bus matrix as a blueprint for the EDM.

2. Paste the table into the corresponding [Draw.io](http://Draw.io) ERD.

3. Model each source in the `prep` database using a source-specific schema name.

4. Create the `prep` tables in the `common_prep` schema as required for the use case.
    Creating `prep` tables in `common_prep` schema is optional and depends on the use case.

5. Provide the dimension tables.
    Each dimension also contains a common record entry with `MD5('-1')` key value to represent missing values.

6. Create the fact tables.
    Fill the facts with the correct dimension keys and use the `MD5('-1')` key value for missing keys.

### File names and folder structure

When organizing a self-service data environment, it is critical to carefully plan the naming conventions.
The goal is to make it easier for beginners and professionals alike to navigate the Lakehouse.

The creation of a *uniform* pattern for the **naming of
files** is also of [critical importance in dbt](https://docs.getdbt.com/blog/on-the-importance-of-naming).
File names must be *unique* and match the name of the model,
when it is selected and created in the Lakehouse.

We recommend including as much unique information as possible in the
file name, including a prefix for the
*layer ([`common_prep`](./cdw.md#File names and folder structure), [`common`](./cdw.md), [`sources`](./stg.md))*,
in which the model exists.
In addition, important grouping information and specific
information about the entity or transformation should be represented in the model.

!!! note

    In creating the following best practices, we drew heavily on dbt best practices for content, including:

    - [How we structure our dbt projects | dbt Developer Hub](https://docs.getdbt.com/guides/best-practices/how-we-structure/1-guide-overview)
    - [Stakeholder-friendly model names: Model naming conventions that give context | dbt Developer Blog](https://docs.getdbt.com/blog/stakeholder-friendly-model-names)
    - [On the Importance of Naming: Model Naming Conventions (Part 1) | dbt Developer Blog](https://docs.getdbt.com/blog/on-the-importance-of-naming)

#### Folder structure (schemas)

The **folder structure** is extremely important in dbt. As with any software project, we not only need a consistent structure to find our way around the code base,
but our folder structure is also one of the most important interfaces for understanding the project's internal
[What is data lineage? | dbt Developer Hub.](https://docs.getdbt.com/terms/data-lineage)

Also, we can use our folder structure as a means of selection in the
[dbt-Selektorsyntax](https://docs.getdbt.com/reference/node-selection/syntax).

!!! example

    For example, if we loaded new Shopify data with the above structure and want to run all models built on our Shopify data,
    we can simply run `dbt build --select source.shopify_en+` and we are ready to build more up-to-date E-commerce orders reports.

We have defined three schemas within our dbt project that are essential for our purposes:
`source`, `common_prep` and `common`, each of which serves a different purpose in terms of information architecture.

#### File names

1. **RAW**-tables: The naming of the raw data mostly corresponds 1:1 to the naming in the data source and is given by the used Data-Loader.

2. **SOURCE**-tables: `src__<datasource>__<name_of_table>` - Used to (very) lightly clean up raw data.
    Primarily only data type changes (`CAST`) and column name changes (`AS`) should be made here - see also
    [SOURCES-Schema](stg.md).

3. **PREP**-tables: `prp__<datasource>__<name_of_table>` - Used to (very) lightly clean up raw data.
    Primarily only data type changes (`CAST`) and column name changes (`AS`) should be made here - see also
    [COMMON_PREP-Schema](dl.md).

4. **FACT**-tables: `fct__<verb>` - Facts represent events or real occurrences in a business process.
    Facts can often be identified by representing the action or `verb`. (e.g. session = `fct__session`, transaction =. `fct__transaction`) - see also
    [COMMON-Schema](cdw.md).

5. **DIMENSIONS**-tables: `dim__<noun>` - Dimensions provide a descriptive context for the facts.
    Dimensions can often be identified because they are "nouns", such as a person, place, or thing (e.g., customer = `dim__customer`, employee = `dim__employee`).
    The dimension attributes act as "adjectives" (e.g. type of customer, department of employee) - see also
    [COMMON-Schema](cdw.md).

6. **MART**-tables: `mrt__<subject>` – Connects existing dimension and fact tables with minimal filters and aggregations.
    Because they have minimal filters and aggregations, mart tables can be used for a variety of reporting purposes.
    Are often used for performance optimization reasons - see also
    [COMMON-Schema](cdw.md).

7. **REPORT**-tables: `rpt__<subject>` – Can be built on `dim__`, `fct__`and `mrt__` tables.
    Very specific filters are applied that make report tables applicable for a narrow group of reporting purposes.

8. **PUMP**-tables: `pmp__<subject>` – Can be built on `dim__`, `fct__`, `mrt__` and `rpt__` tables.
    Used for models that are passed into a third-party tool (*reverse ETL*).

#### Other rules

- ✅ **Plural naming** should be used, e.g. `dim_customers`, not `dim_customer`.

- ✅ Separate logical groupings within table names with a *[Dunderscore](https://dataindependent.com/glossary/double-underscore-dunder/)* (`__`), "normal" spaces with a regular underscore (`_`).

- ✅ Use prefixes in table and column names to group similar data. Data remains logically grouped when sorted alphabetically, e.g. `dim__geo_location`, `dim__geo_region`, `dim__geo_sub_region`.

- ✅ When naming primary and foreign keys, use the names of the corresponding dimension tables.
    This makes it clear to the user which table needs to be linked to get the desired additional attributes.
    For example, the primary key for `dim__crm_account` is `dim__crm_account_id`.
    When this field appears in `fct__subscription`, it is called `dim__crm_account_id` to make it clear that the user must `JOIN` with `dim__crm_account` to get additional details.

- ❌ Dimension, fact and mart tables must not contain references to operational systems.
    We abstract the name from the source system from which the data originates and use a name that
    describes the business unit or semantic meaning of the data.
    For example, data from Shopify is described in the dimensional model as `store` or `ecommerce`, not `shopify`.

!!! example "Under the link [Data modeling techniques for more modularity](https://www.getdbt.com/analytics-engineering/modular-data-modeling-technique/) you will also find exciting tips on how modeling can be structured in a modular way."

### Modeling Guidelines

#### Keys for dimension tables

- **✅ All dimensions must have a
    [surrogate key](https://de.wikipedia.org/wiki/Surrogatschl%C3%BCssel#:~:text=Ein%20Surrogatschl%C3%BCssel%20\(Stellvertreterschl%C3%BCssel%2C%20englisch%20surrogate,in%20der%20Tabelle%20abgeleitet%20wird.)**.

  - The *hashed* surrogate key is a type of primary key that uniquely identifies each record in a model.
        It is generated by the `dbt_utils.surrogate_key` ([Link](https://github.com/dbt-labs/dbt-utils#generate_surrogate_key-source))
        macro and, unlike a natural key, is not derived from primary data. The main use of the surrogate key is to act as a primary key, linking `dim__` and `fct__` in the dimensional model.
        This allows the data warehouse to not only generate the key, but also control it, protecting the dimensional model from changes in the source system.
        The surrogate key <u>cannot</u> be used to filter tables because it is a hash field - for more information, see also
        [Generating Surrogate Keys Across Warehouses | dbt Developer Blog](https://docs.getdbt.com/blog/sql-surrogate-keys).

  - The surrogate key should be the first column in the final dimension table and have an annotated section labeled `-- Surrogate Keys` so that it can be easily identified.
        The description of the surrogate key should also be added to the columns in the `schema.yml` file.

  - All hash surrogate keys should be prefixed with `dim__` and suffixed with `__sk`. An example is `dim__order_type__sk`. This prefix indicates that the dimension is to be linked with it in the dimensional model.

- **✅ All dimensions must have a natural key.**

  - A natural key is a type of primary key that uniquely identifies each record in a model. The natural key is fetched from the database of the source system and is mostly an *"identifier"* (ID).

  - A natural key can be a single column value or can be composed of multiple columns to create appropriate uniqueness.
        It is <u>not</u> necessary to create a concatenated natural key field in the model, since the
        [surrogate key](https://de.wikipedia.org/wiki/Surrogatschl%C3%BCssel#:~:text=Ein%20Surrogatschl%C3%BCssel%20\(Stellvertreterschl%C3%BCssel%2C%20englisch%20surrogate,in%20der%20Tabelle%20abgeleitet%20wird.)
        provides a [composite key](https://en.wikipedia.org/wiki/Composite_key) anyway.

  - The natural key should be the second column in the dimension table. The key should have an annotated section labeled `-- Natural Key` so that it can be easily identified.
        Also, the description of the natural key should be added to the columns in the `schema.yml` file.

#### Keys for fact tables

- **✅ All fact tables must have a primary key:**

  - The primary key can be either a single column (`surrogate key`), a column (`natural key`), or a set of columns (`composite key`) that are meaningful to the end user and uniquely identify a row in a table.

  - The primary key should always be the first column in the fact table.
        The `dbt_utils.surrogate_key` ([Link](https://github.com/dbt-labs/dbt-utils#generate_surrogate_key-source)) can be used to create the key.

  - The primary key should have a commented section in the SQL script called `--Primars Keys` so that it can be easily identified.

  - The name of the key should be the table name without the prefix `fct_` and with the suffix `__pk` *at the end*. It is <u>not</u> necessary to include `id` in the field name.

- **✅ All fact tables should have a section with foreign keys:**

  - The foreign key section should be an annotated section called `-- Foreign Keys`.
        The foreign keys are the hashed surrogate keys from the dimensions.
        The star schema should be associated and materialized with hashed surrogate keys.

  - The annotated section `-- Foreign Keys` can also be divided into the subsections `-- Conformed Dimensions` and `-- Local Dimensions` for the foreign keys.
        This adds to readability and makes it easier to identify the **conformed** and **local dimensions**

#### Additional guidelines

- ✅ The dimensional model should be easy to use and designed for the end user.
    Dimensional models, unlike source models, are (very) likely to be denormalized, making them easier to read and interpret and, by reducing the number of links, enabling (cost-)efficient and at the same time higher-performance queries.

- ❌ When creating dimensions, we prefer not to use other dimensions to create *derived* dimensions.
    This can lead to spaghetti code, which is difficult to understand from an organizational point of view and accordingly makes little sense.

- ✅ `fct__` and `dim__` models should be materialized as **tables** to improve query performance.

## 🐌 Slowly Changing Dimensions & Snapshots

Broadly speaking, there are two perspectives used in data analysis:
the **current** view and the **historical view**.
In the current view, an analyst uses the most current values for the dimensions
to analyze facts, regardless of how those values may have looked in the past.
However, sometimes it is necessary to look at the world as it was in an earlier period
when values in a dimension were different. For example, we can look at sales figures
based on an earlier product catalog, or calculate the number of customers
in a particular country over time to gain insight into customers who regularly change their address.

We use two *types* of dimensions to cover both current and historical views of the data.
For a current view, a **type 1** dimension contains the current values for each attribute.
For historical analysis, a *slowly changing dimension* (also known as SCD) of **type 2**
can track infrequent changes to the attributes of a dimension and capture the time period during which those values were valid.
This is different from an event/activity table because the attribute values do not *have to* change, but *may* change.
Changes to objects with life cycles (e.g. opportunities) are recorded in an activity table.

For more information on the two dimension types, click here:

1. **[Typ 1](https://www.kimballgroup.com/2008/08/slowly-changing-dimensions/)**:
    Dimension values are overwritten when they are updated.
    This provides a view of the current state of the data without historical context.

2. **[Typ 2](https://www.kimballgroup.com/2008/09/slowly-changing-dimensions-part-2/)**:
    Dimension values are added when they are updated.
    Each record in the dimension has associated data (`valid_from` and `valid_to`) that indicates
    when the value was actively used in the source data.
    Using this data, we can look back at what the universe looked like at an earlier time.

Slowly Changing Dimensions are very useful in conjunction with Snapshot tables.
A snapshot table shows the history of an object and provides analysts with
a timeline of changes made to the object from the day it was created to the present day.
For example, an analyst could track a *sale opportunity* from the day it was created to each of its states and see what state it is in today.

The end result of this process is a model that has a format similar to the following example:

| id  |  attribute   | valid_from_date | valid_to_date |
|-----|--------------|-----------------|---------------|
| 1   | 'open'       | 2022-01-01      | 2021-01-02    |
| 1   | 'validating' | 2022-01-02      | 2022-01-02    |
| 1   | 'approved'   | 2022-01-02      | 2022-01-03    |
| 1   | 'closed'     | 2022-01-03      | 2022-01-05    |
| 1   | 'approved'   | 2022-01-05      | NULL          |
| 2   | 'open'       | 2022-01-01      | 2022-01-05    |
| 2   | 'approved'   | 2022-01-05      | NULL          |

**Tip**: It may be helpful to add a column of logic to display the most recent record in a Slowly Changing dimension.

For performance reasons, it is helpful to keep the Slowly Changing Dimension at the granularity in the example above for as long as possible.
However, it is often easier for users to understand a Slowly Changing Dimension when it is expanded to a daily snapshot.
The above example is transformed into the table below:

| id  | attribute    | date                     |
|-----|--------------|--------------------------|
| 1   | 'open'       | 2022-01-01               |
| 1   | 'validating' | 2022-01-02               |
| 1   | 'approved'   | 2022-01-02               |
| 1   | 'approved'   | 2022-01-03               |
| 1   | 'closed'     | 2022-01-03               |
| 1   | 'closed'     | 2022-01-04               |
| 1   | 'closed'     | 2022-01-05               |
| 1   | 'approved'   | 2022-01-05               |
| 1   | 'approved'   | repeat until chosen date |
| 2   | 'open'       | 2022-01-01               |
| 2   | 'open'       | 2022-01-02               |
| 2   | 'open'       | 2022-01-03               |
| 2   | 'open'       | 2022-01-04               |
| 2   | 'open'       | 2022-01-05               |
| 2   | 'approved'   | 2022-01-05               |
| 2   | 'approved'   | repeat until chosen date |

In the [Enterpise Data Model](#), we introduce the granularity *"daily"* in the `COMMON` schema
so that the snapshot models are available in our Power BI reporting tool.
These daily snapshot models should end with the suffix `__daily_snapshot`.

If a Slowly Changing dimension requires additional business logic beyond what comes from the source system
and is stored in a `source` model, it is best to create a staging model in the `COMMON_PREP` schema
with the transformations and then create the Slowly Changing dimension and daily snapshot model from the `COMMON_PREP` model.

The dbt solution for creating snapshot tables sets the `valid_to` field for the current version of a record to `NULL`,
as shown in the first example above. This is how the data is represented in the `source` models.
When this is converted to a daily snapshot in the `COMMON` schema, the analyst has the flexibility to
decide how to set the end date (today's date, a future date, into the infinite future), depending on the use case.

## 🔗 Useful links and resources

- [<u>dbt Discourse about Kimball dimensional modelling</u>](https://discourse.getdbt.com/t/is-kimball-dimensional-modeling-still-relevant-in-a-modern-data-warehouse/225/6) in modern data warehouses including some important
    ideas why we should still use Kimball

- [<u>Dimensional modelling manifesto</u>](https://www.kimballgroup.com/1997/08/a-dimensional-modeling-manifesto/)

- [<u>Dimensional Modelling techniques</u>](https://www.kimballgroup.com/data-warehouse-business-intelligence-resources/kimball-techniques/dimensional-modeling-techniques/) by Kimball Group

- [Best practices of dimensional modeling in the Douglas context](https://douglas.atlassian.net/wiki/spaces/DANDI/pages/6415254547/Best+Practices+der+dimensionalen+Modellierung+im+Douglas-Kontext)
