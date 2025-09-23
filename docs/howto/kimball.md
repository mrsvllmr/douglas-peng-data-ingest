# How To Build A Dimensional Model

**Dimensional modeling**, the process of building our [**Enterprise Data Model :material-compass-rose:**](https://portal.data.douglas.cloud/platform/enterprise_data_model.html), is one of many data modeling techniques that are used by data practitioners to organize and present data for analytics. Other data modeling techniques include

* **Data Vault** (_DV_),
* **Third Normal Form** (_3NF_) and
* **One Big Table** (_OBT_) to name a few.

While the relevance of dimensional modeling has been debated by data practitioners, it is still one of the most widely adopted data modeling technique for analytics.

<figure markdown>
  ![normalization](./assets/data_modelling.png){: style="width:600px"}
  <figcaption>Data modeling techniques on a normalization vs denormalization scale</figcaption>
</figure>

!!! note

    Despite its popularity, resources on how to create dimensional models using [data build tool (dbt) :simple-dbt:](https://portal.data.douglas.cloud/platform/dbt/what_is_dbt.html) remain scarce and lack detail. This tutorial aims to solve this by providing the **definitive guide to dimensional modeling** with `dbt`.

By the end of this tutorial, you will:

* Understand dimensional modeling **concepts**
* Set up a **mock dbt project** and database
* Identify the **business process** to model
* **Identify** the fact and dimension tables
* Create the **dimension** tables
* Create the **fact** table
* Document the dimensional model **relationships**
* **Consume** the dimensional model

## Dimensional modeling

**Dimensional modeling** is a technique introduced by Ralph Kimball in 1996 with his book, [**The Data Warehouse Toolkit**](https://www.kimballgroup.com/data-warehouse-business-intelligence-resources/books/data-warehouse-dw-toolkit/).

The goal of dimensional modeling is to take raw data and transform it into **Fact** and **Dimension** tables that represent the business and its processes.

<figure markdown>
  ![3nf](./assets/3nf_to_dimensional_model.png){: style="height:600px"}
  <figcaption>Raw 3NF data to dimensional model</figcaption>
</figure>

The **benefits** of dimensional modeling are:

* **Simpler data model for analytics**: Users of dimensional models do not need to perform complex `JOIN`s when consuming a dimensional model for analytics. Performing `JOIN`s between _fact_ and _dimension_ tables are made simple through the use of surrogate keys.

* [**Don’t repeat yourself** (_DRY_)](https://docs.getdbt.com/terms/dry): Dimensions can be easily re-used with other fact tables to avoid duplication of effort and code logic. Reusable dimensions are referred to as _conformed dimensions_.

* **Faster data retrieval**: Analytical queries executed against a dimensional model are _significantly faster_ than a 3NF model since data transformations like joins and aggregations have been already applied.

* **Close alignment with actual business processes**: Business processes and metrics are modeled and calculated as part of dimensional modeling. This helps ensure that the modeled data is _easily usable_.

!!! info "For more information on dimensional modeling, see [What is an EDM?](../modelling/enterprise_data_model.md)."

Now that we understand the broad concepts and benefits of dimensional modeling, let’s get hands-on and create our first dimensional model using [**data build tool (dbt) :simple-dbt:**](https://portal.data.douglas.cloud/platform/dbt/what_is_dbt.html).

## Part 1️⃣: Setup dbt project and database

### Step 1: Before you get started

Before you can get started:

* [x] You must have **PostgreSQL :simple-postgresql:** installed. Download and install the database using the following [link](https://www.postgresql.org/download/)
* [x] You must have **Python 3.8 :simple-python:** or above installed
* [x] You must have [**data build tool (dbt) :simple-dbt:**](https://portal.data.douglas.cloud/platform/dbt/what_is_dbt.html) version 1.3.0 or above installed
* [x] You should have a basic understanding of [SQL](https://www.sqltutorial.org/)
* [x] You should have a basic understanding of [dbt](https://portal.data.douglas.cloud/trainings/dbt_external_ressources.html)

### Step 2: Clone the repository

Clone the [**Github :simple-github:** repository](https://github.com/Data-Engineer-Camp/dbt-dimensional-modelling) by running this command in your terminal:

```bash
git clone https://github.com/Data-Engineer-Camp/dbt-dimensional-modelling.git
cd dbt-dimensional-modelling/adventureworks
```

### Step 3: Install `dbt` database adaptors

Install the relevant database adaptor for your database:

```bash
# install adaptor for postgresql
pip install dbt-postgres
```

### Step 4: Setup `dbt` profile

The dbt profile (see `adventureworks/profiles.yml`) has already been pre-configured for you. Verify that the configurations are set correctly based on your database credentials:

```yaml
adventureworks:
  target: postgres

  # supported databases: postgres
  outputs:
    postgres:
      type: postgres
      host: localhost
      user: postgres
      password: postgres
      port: 5432
      dbname: adventureworks # create this empty database beforehand
      schema: dbo
      threads: 12
```

### Step 5: Install `dbt` dependencies

We use packages like [`dbt_utils`](https://hub.getdbt.com/dbt-labs/dbt_utils/latest/) in this project, and we need to install the libraries for this package by running the command:

```bash
dbt deps
```

### Step 6: Seed your database

We are using [`dbt seeds`](https://docs.getdbt.com/docs/build/seeds) (see `adventureworks/seeds/*`) to insert _AdventureWorks_ data into your database:

```bash
# seed postgres
dbt seed --target postgres
```

### Step 7: Examine the database source schema

All data generated by the business is stored on an OLTP database – think of it like our **SAP :simple-sap:** system. The **Entity Relationship Diagram** (_ERD_) of the database has been provided to you.

Examine the database source schema below, paying close attention to:

* Tables
* Keys
* Relationships

<figure markdown>
  ![source_schema](./assets/source_schema.png){: style="width:700px"}
  <figcaption>Source schema</figcaption>
</figure>

### Step 8: Query the tables

Get a better sense of what the records look like by executing `SELECT` statements using your database's SQL editor.

For example:

```sql
select * from sales.salesorderheader limit 10;
```

Output:

```bash
┌──────────────┬──────────────┬─────────────────┬───┬───────────────┬─────────────────────┬────────────────┐
│ salesorderid │ shipmethodid │ billtoaddressid │ … │ salespersonid │      shipdate       │ accountnumber  │
│    int32     │    int32     │      int32      │   │     int32     │      timestamp      │    varchar     │
├──────────────┼──────────────┼─────────────────┼───┼───────────────┼─────────────────────┼────────────────┤
│        43659 │            5 │             985 │ … │           279 │ 2011-06-07 00:00:00 │ 10-4020-000676 │
│        43660 │            5 │             921 │ … │           279 │ 2011-06-07 00:00:00 │ 10-4020-000117 │
│        43661 │            5 │             517 │ … │           282 │ 2011-06-07 00:00:00 │ 10-4020-000442 │
│        43662 │            5 │             482 │ … │           282 │ 2011-06-07 00:00:00 │ 10-4020-000227 │
│        43663 │            5 │            1073 │ … │           276 │ 2011-06-07 00:00:00 │ 10-4020-000510 │
│        43664 │            5 │             876 │ … │           280 │ 2011-06-07 00:00:00 │ 10-4020-000397 │
│        43665 │            5 │             849 │ … │           283 │ 2011-06-07 00:00:00 │ 10-4020-000146 │
│        43666 │            5 │            1074 │ … │           276 │ 2011-06-07 00:00:00 │ 10-4020-000511 │
│        43667 │            5 │             629 │ … │           277 │ 2011-06-07 00:00:00 │ 10-4020-000646 │
│        43668 │            5 │             529 │ … │           282 │ 2011-06-07 00:00:00 │ 10-4020-000514 │
├──────────────┴──────────────┴─────────────────┴───┴───────────────┴─────────────────────┴────────────────┤
│ 10 rows                                                                             23 columns (6 shown) │
└──────────────────────────────────────────────────────────────────────────────────────────────────────────┘
```

When you’ve successfully set up the dbt project and database, we can now move into the next part to identify the tables required for a dimensional model.

## Part 2️⃣: Identify the business process

Now that you’ve set up the dbt project, database, and have taken a peek at the schema, it’s time for you to **identify the business process**.

Identifying the business process is done in **collaboration with the business user**. The business user has context around the business objectives and business processes, and can provide you with that information.

<figure markdown>
  ![convo](./assets/conversation_modeling.png){: style="width:600px"}
  <figcaption>Conversation between business user and analytics engineer</figcaption>
</figure>

!!! quote "Upon speaking with the CEO of AdventureWorks, you learn the following information:"

    AdventureWorks manufactures bicycles and sells them to consumers (B2C) and businesses (B2B). The bicycles are shipped to customers from all around the world. As the CEO of the business, I would like to know how much revenue we have generated for the year ending 2011, broken down by:

    - Product category and subcategory
    - Customer
    - Order status
    - Shipping country, state, and city

Based on the information provided by the business user, you have identified that the business process in question is the **Sales process**. In the next part, you are going to **design a dimensional model** for the Sales process.

## Part 3️⃣: Identify the fact and dimension tables

Based on the information provided from the earlier part, we want to create a _dimensional model_ that represents that business’ **Sales process** and also be able to slice and dice the data by:

* Product category and subcategory
* Customer
* Order status
* Shipping country, state, and city
* Date (year, month, day)

### Fact tables

!!! info "What is a fact table?"

    [**Fact tables**](https://www.kimballgroup.com/data-warehouse-business-intelligence-resources/kimball-techniques/dimensional-modeling-techniques/facts-for-measurement/) are database tables that represent a **business process** in the real world. Each record in the fact table represents a business event such as a:

    - Item sale
    - Website click
    - Production work order

There are two tables in the sales `schema` that catch our attention. These two tables can be used to create the **fact** table for the sales process:

* The `sales.salesorderheader` table contains information about the credit card used in the order, the shipping address, and the customer. Each record in this table represents an **order header** that contains one or more order details.

* The `sales.salesorderdetail` table contains information about the **product that was ordered**, and the order quantity and unit price, which we can use to calculate the revenue. Each record in this table represents a single order detail.

<figure markdown>
  ![example](./assets/sales_orderheader_detail.png){: style="width:600px"}
  <figcaption>Sales Order Header and Detail</figcaption>
</figure>

Let’s define a **fact** table called `fct_sales` which joins `sales.salesorderheader` and `sales.salesorderdetail` together.

Each **record** in the `fct_sales` table (also known as the _grain_) is an _order detail_.

<figure markdown>
  ![fact](./assets/fct_sales.png){: style="width:300px"}
  <figcaption>fct_sales table</figcaption>
</figure>

### Dimension tables

!!! info

    [**Dimension tables**](https://www.kimballgroup.com/data-warehouse-business-intelligence-resources/kimball-techniques/dimensional-modeling-techniques/dimensions-for-context/) are used to represent **contextual** or **descriptive information for a business process** event. Examples of dimensions include:

    - _Customer details_: Who is the customer for a particular order number?
    - _Website click location details_: Which button is the user clicking on?
    - _Product details_: What are the details of the product that was added to the cart?

Based on the business questions that our business user would like answered, we can identify several tables that would contain useful contextual information for our business process:

* `person.address`
* `person.countryregion`
* `production.product`
* `production.productcategory`
* `sales.customer`
* `sales.store`
* And many more …

There are different ways we could create the dimension tables. We could use the existing **relationships between the tables** as depicted in the diagram below.

<figure markdown>
  ![snowflake](./assets/snowflake_schema.png){: style="width:600px"}
  <figcaption>Snowflake schema</figcaption>
</figure>

This is known as a **snowflake schema design**, where the fact table is the centre of the snowflake, and there are many fractals branching off the centre of the snowflake. However, this results in many `JOIN`s that need to be performed by the consumer of the dimensional model.

Instead, we can denormalize the dimension tables by performing `JOIN`s.

<figure markdown>
  ![starschema](./assets/star.png){: style="width:350px"}
  <figcaption>Star schema</figcaption>
</figure>

This is known as a **star schema** and this approach reduces the amount of joins that need to be performed by the consumer of the dimensional model.

<figure markdown>
  ![star-schema](./assets/scd.png){: style="width:650px"}
  <figcaption>Example of an star schema</figcaption>
</figure>

Using the **star schema approach**, we can identify 6 dimensions as shown below that will help us answer the business questions:

<figure markdown>
  ![dimensions](./assets/dimension_tables.png){: style="width:350px"}
  <figcaption>Dimension tables</figcaption>
</figure>

These **dimensions** are…

`dim_product`
: a dimension table that joins `product`, `productsubcategory`, `productcategory`

`dim_address`
: a dimension table that joins `address`, `stateprovince`, `countryregion`

`dim_customer`
: a dimension table that joins `customer`, `person`, `store`

`dim_credit_card`
: a dimension table created from `creditcard`

`dim_order_status`
: a dimension table created by taking distinct statuses from `salesorderheader`

`dim_date`
: a specially generated dimension table containing date attributes using the [dbt_date](https://hub.getdbt.com/calogica/dbt_date/latest/) package.

In the next part, we use [**data build tool (dbt) :simple-dbt:**](https://portal.data.douglas.cloud/platform/dbt/what_is_dbt.html) to create the **fact** and **dimension** tables we have identified.

## Part 4️⃣: Create the dimension tables

Let's first create `dim_product`. The other dimension tables will use the same steps that we’re about to go through.

### Step 1: Create model files

Let’s create the new `dbt` model files that will contain our transformation code. Under `adventureworks/models/marts/`, create two files:

* `dim_product.sql`: This file will contain our SQL **transformation** code.
* `dim_product.yml`: This file will contain our **documentation** and **tests** for `dim_product` .

```
adventureworks/models/
└── marts
    ├── dim_product.sql
    ├── dim_product.yml
```

### Step 2: Fetch data from the upstream tables

In `dim_product.sql`, you can select data from the upstream tables using **Common Table Expressions** (_CTEs_).

```sql linenums="1"
with stg_product as (
    select *
    from {{ ref('product') }}
),

stg_product_subcategory as (
    select *
    from {{ ref('productsubcategory') }}
),

stg_product_category as (
    select *
    from {{ ref('productcategory') }}
)

...
```

We use the [`ref()`](https://docs.getdbt.com/reference/dbt-jinja-functions/ref) function to reference the upstream tables and create a [**Directed Acyclic Graph** (_DAG_)](https://docs.getdbt.com/terms/dag) of the dependencies.

### Step 3: Perform the joins

Next, perform the joins between the [CTE](https://docs.getdbt.com/terms/cte) tables using the appropriate join keys.

```sql linenums="1"
...

select
    ...
from stg_product
left join stg_product_subcategory on stg_product.productsubcategoryid = stg_product_subcategory.productsubcategoryid
left join stg_product_category on stg_product_subcategory.productcategoryid = stg_product_category.productcategoryid
```

### Step 4: Create the surrogate key

!!! tip
    [**Surrogate keys**](https://www.kimballgroup.com/1998/05/surrogate-keys/) provide consumers of the dimensional model with an easy-to-use key to join the **fact** and **dimension** tables together, without needing to understand the underlying business context.

There are several approaches to creating a [**surrogate key**](https://docs.getdbt.com/terms/surrogate-key):

* **Hashing surrogate key**: a surrogate key that is constructed by hashing the unique keys of a table (e.g. `md5(key_1, key_2, key_3)` ).

* **Incrementing surrogate key**: a surrogate key that is constructed by using a number that is always incrementing (e.g. `row_number()`).

* **Concatenating surrogate key**: a surrogate key that is constructed by concatenating the unique key columns (e.g. `concat(key_1, key_2, key_3)` ).

We are using arguably the easiest approach which is to perform a **hash on the unique key columns** of the dimension table. This approach removes the hassle of performing a `JOIN` with dimension tables when generating the surrogate key for the fact tables later.

To generate the surrogate key, we use a `dbt` [`macro`](https://docs.getdbt.com/docs/build/jinja-macros) that is provided by the [`dbt_utils` :simple-github:](https://github.com/dbt-labs/dbt-utils) package called [`generate_surrogate_key()`](https://github.com/dbt-labs/dbt-utils#generate_surrogate_key-source).

The generate surrogate key macro uses the appropriate hashing function from your database to generate a surrogate key from a list of key columns (e.g. `md5()`, `hash()`). Read more about the [generate_surrogate_key macro](https://docs.getdbt.com/blog/sql-surrogate-keys).

```sql linenums="1"
...

select
    {{ dbt_utils.generate_surrogate_key(['stg_product.productid']) }} as product_key,
    ...
from stg_product
left join stg_product_subcategory on stg_product.productsubcategoryid = stg_product_subcategory.productsubcategoryid
left join stg_product_category on stg_product_subcategory.productcategoryid = stg_product_category.productcategoryid
```

### Step 5: Select dimension table columns

You can now select the dimension table columns so that they can be used in conjunction with the fact table later. We select columns that will help us answer the business questions identified earlier.

```sql linenums="1"
...

select
    {{ dbt_utils.generate_surrogate_key(['stg_product.productid']) }} as product_key,
    stg_product.productid,
    stg_product.name as product_name,
    stg_product.productnumber,
    stg_product.color,
    stg_product.class,
    stg_product_subcategory.name as product_subcategory_name,
    stg_product_category.name as product_category_name
from stg_product
left join stg_product_subcategory on stg_product.productsubcategoryid = stg_product_subcategory.productsubcategoryid
left join stg_product_category on stg_product_subcategory.productcategoryid = stg_product_category.productcategoryid
```

### Step 6: Choose a materialization type

You may choose from one of the following [**materialization types**](https://docs.getdbt.com/docs/build/materializations) supported by [**data build tool (dbt) :simple-dbt:**](https://portal.data.douglas.cloud/platform/dbt/what_is_dbt.html):

* [**View**](https://docs.getdbt.com/docs/build/materializations#view)
* [**Table**](https://docs.getdbt.com/docs/build/materializations#table)
* [**Incremental**](https://docs.getdbt.com/docs/build/materializations#incremental)

It is common for dimension tables to be materialized as `table` or `view` since the data volumes in dimension tables are generally not very large. In this example, we have chosen to go with `table`, and have set the materialization type for all dimensional models in the `marts` schema to '`table`' in `dbt_project.yml`

```yaml linenums="1"
models:
  adventureworks:
    marts:
      +materialized: table
      +schema: marts
```

!!! warning
     Keep in mind, that outside of this example, dimension tables should always be materialized as `table` in our projects.

### Step 7: Create model documentation and tests

Alongside our `dim_product.sql` model, we can populate the corresponding `dim_product.yml` file to document and test our model.

```yaml linenums="1"
version: 2

models:
  - name: dim_product
    columns:
      - name: product_key
        description: The surrogate key of the product
        data_tests:
          - not_null
          - unique
      - name: productid
        description: The natural key of the product
        data_tests:
          - not_null
          - unique
      - name: product_name
        description: The product name
        data_tests:
          - not_null
```

!!! example "Your future documentation will be accessible through our [Data Catalog](https://datacatalog.data.douglas.cloud)."

### Step 8: Build dbt models

Execute the [`dbt run`](https://docs.getdbt.com/reference/commands/run) and [`dbt test`](https://docs.getdbt.com/reference/commands/run) commands to run and test your dbt models:

```bash
dbt run && dbt test
```

We have now completed all the steps to create a dimension table. We can now repeat the same steps to all dimension tables that we have identified earlier. Make sure to create all dimension tables before moving on to the next part.

## Part 5️⃣: Create the fact table

After we have created all required dimension tables, we can now create the fact table for `fct_sales`.

### Step 1: Create model files

Let’s create the new dbt model files that will contain our transformation code. Under `adventureworks/models/marts/`, create two files:

* `fct_sales.sql` : This file will contain our SQL **transformation** code.
* `fct_sales.yml` : This file will contain our **documentation** and **tests** for `fct_sales`.

```
adventureworks/models/
└── marts
    ├── fct_sales.sql
    ├── fct_sales.yml
```

### Step 2: Fetch data from the upstream tables

To answer the business questions, we need columns from both `salesorderheader` and `salesorderdetail`. Let’s reflect that in `fct_sales.sql` :

```sql linenums="1"
with stg_salesorderheader as (
    select
        salesorderid,
        customerid,
        creditcardid,
        shiptoaddressid,
        status as order_status,
        cast(orderdate as date) as orderdate
    from {{ ref('salesorderheader') }}
),

stg_salesorderdetail as (
    select
        salesorderid,
        salesorderdetailid,
        productid,
        orderqty,
        unitprice,
        unitprice * orderqty as revenue
    from {{ ref('salesorderdetail') }}
)

...
```

### Step 3: Perform joins

The grain of the `fct_sales` table is **one record** in the `SalesOrderDetail` table, which describes the quantity of a product within a `SalesOrderHeader`. So we perform a join between `salesorderheader` and `salesorderdetail` to achieve that _grain_.

```sql linenums="1"
...

select
    ...
from stg_salesorderdetail
inner join stg_salesorderheader on stg_salesorderdetail.salesorderid = stg_salesorderheader.salesorderid
```

### Step 4: Create the surrogate key

Next, we create the **surrogate key** to uniquely identify each row in the fact table. Each row in the `fct_sales` table can be uniquely identified by the `salesorderid` and the `salesorderdetailid` which is why we use both columns in the `generate_surrogate_key()` macro.

```sql linenums="1"
...

select
    {{ dbt_utils.generate_surrogate_key(['stg_salesorderdetail.salesorderid', 'salesorderdetailid']) }} as sales_key,
        ...
from stg_salesorderdetail
inner join stg_salesorderheader on stg_salesorderdetail.salesorderid = stg_salesorderheader.salesorderid
```

### Step 5: Select fact table columns

You can now select the fact table columns that will help us answer the business questions identified earlier. We want to be able to calculate the _amount of revenue_, and therefore we include a column revenue per sales order detail which was calculated above by `unitprice * orderqty as revenue`.

```sql linenums="1"
...

select
    {{ dbt_utils.generate_surrogate_key(['stg_salesorderdetail.salesorderid', 'salesorderdetailid']) }} as sales_key,
    stg_salesorderdetail.salesorderid,
    stg_salesorderdetail.salesorderdetailid,
    stg_salesorderdetail.unitprice,
    stg_salesorderdetail.orderqty,
    stg_salesorderdetail.revenue
from stg_salesorderdetail
inner join stg_salesorderheader on stg_salesorderdetail.salesorderid = stg_salesorderheader.salesorderid
```

### Step 6: Create foreign surrogate keys

We want to be able to _slice and dice_ our fact table against the dimension tables we have created in the earlier step. So we need to create the **foreign surrogate keys** that will be used to join the fact table back to the dimension tables.

We achieve this by applying the `generate_surrogate_key()` macro to the _same unique id columns_ that we had previously used when generating the surrogate keys in the dimension tables.

```sql linenums="1"
...

select
    {{ dbt_utils.generate_surrogate_key(['stg_salesorderdetail.salesorderid', 'salesorderdetailid']) }} as sales_key,
    {{ dbt_utils.generate_surrogate_key(['productid']) }} as product_key,
    {{ dbt_utils.generate_surrogate_key(['customerid']) }} as customer_key,
    {{ dbt_utils.generate_surrogate_key(['creditcardid']) }} as creditcard_key,
    {{ dbt_utils.generate_surrogate_key(['shiptoaddressid']) }} as ship_address_key,
    {{ dbt_utils.generate_surrogate_key(['order_status']) }} as order_status_key,
    {{ dbt_utils.generate_surrogate_key(['orderdate']) }} as order_date_key,
    stg_salesorderdetail.salesorderid,
    stg_salesorderdetail.salesorderdetailid,
    stg_salesorderdetail.unitprice,
    stg_salesorderdetail.orderqty,
    stg_salesorderdetail.revenue
from stg_salesorderdetail
inner join stg_salesorderheader on stg_salesorderdetail.salesorderid = stg_salesorderheader.salesorderid
```

### Step 7: Choose a materialization type

It is common for fact tables to be materialized as `incremental` or `table` depending on the data volume size.

[**As a rule of thumb**](https://docs.getdbt.com/docs/build/incremental-models#when-should-i-use-an-incremental-model), if you are transforming millions or billions of rows, then you should start using the `incremental` materialization. In this example, we have chosen to go with `table` for simplicity.

!!! warning

    Keep in mind, that outside of this example, fact tables should always be materialized as `table` in our projects.

### Step 8: Create model documentation and tests

Alongside our `fct_sales.sql` model, we can populate the corresponding `fct_sales.yml` file to document and test our model.

```yaml linenums="1"
version: 2

models:
  - name: fct_sales
    columns:

      - name: sales_key
        description: The surrogate key of the fct sales
        data_tests:
          - not_null
          - unique

      - name: product_key
        description: The foreign key of the product
        data_tests:
          - not_null

      - name: customer_key
        description: The foreign key of the customer
        data_tests:
          - not_null

      ...

      - name: orderqty
        description: The quantity of the product
        data_tests:
          - not_null

      - name: revenue
        description: The revenue obtained by multiplying unitprice and orderqty
```

!!! example "Your future documentation will be accessible through our [Data Catalog](https://datacatalog.data.douglas.cloud/signin)."

### Step 9: Build dbt models

Execute the [`dbt run`](https://docs.getdbt.com/reference/commands/run) and [`dbt test`](https://docs.getdbt.com/reference/commands/run) commands to run and test your dbt models:

```bash
dbt run && dbt test
```

!!! success "Great work, you have successfully created your very first fact and dimension tables! Our dimensional model is now complete! 🎉"

## Part 6: Document the dimensional model relationships

Let’s make it easier for consumers of our dimensional model to **understand the relationships** between tables by creating an [**Entity Relationship Diagram** (_ERD_)](https://www.visual-paradigm.com/guide/data-modeling/what-is-entity-relationship-diagram/).

<figure markdown>
  ![erd](./assets/target_schema.png){: style="width:500px"}
  <figcaption>Final dimensional model ERD</figcaption>
</figure>

!!! danger "Part 7 still under heavy construction"
    The following section still has to be conceptualized and implemented.
    It **does not** represent our current setup and ways of doing.

    Stay tuned for [**News**.](https://portal.data.douglas.cloud/blog/index.html)

## Part 7: Consume dimensional model

Finally, we can consume our dimensional model by connecting our data warehouse to our Business Intelligence (BI) tools such as [**Power BI** :simple-powerbi:](https://portal.data.douglas.cloud/platform/powerbi/powerbi_what_is_powerbi.html).

Most modern BI tools have a built-in semantic layer that supports relationships between tables, which is required if we want to consume the dimensional models directly without any additional data transformation.

If your favorite tool doesn’t have a semantic layer that supports relationships, then you will have to reflect that relationship by creating a **One Big Table** (_OBT_) that joins the fact table against all of its dimension tables.

```sql linenums="1"
with f_sales as (
    select * from {{ ref('fct_sales') }}
),

d_customer as (
    select * from {{ ref('dim_customer') }}
),

d_credit_card as (
    select * from {{ ref('dim_credit_card') }}
),

d_address as (
    select * from {{ ref('dim_address') }}
),

d_order_status as (
    select * from {{ ref('dim_order_status') }}
),

d_product as (
    select * from {{ ref('dim_product') }}
),

d_date as (
    select * from {{ ref('dim_date') }}
)

select
    {{ dbt_utils.star(from=ref('fct_sales'), relation_alias='f_sales', except=[
        "product_key", "customer_key", "creditcard_key", "ship_address_key", "order_status_key", "order_date_key"
    ]) }},
    {{ dbt_utils.star(from=ref('dim_product'), relation_alias='d_product', except=["product_key"]) }},
    {{ dbt_utils.star(from=ref('dim_customer'), relation_alias='d_customer', except=["customer_key"]) }},
    {{ dbt_utils.star(from=ref('dim_credit_card'), relation_alias='d_credit_card', except=["creditcard_key"]) }},
    {{ dbt_utils.star(from=ref('dim_address'), relation_alias='d_address', except=["address_key"]) }},
    {{ dbt_utils.star(from=ref('dim_order_status'), relation_alias='d_order_status', except=["order_status_key"]) }},
    {{ dbt_utils.star(from=ref('dim_date'), relation_alias='d_date', except=["date_key"]) }}
from f_sales
left join d_product on f_sales.product_key = d_product.product_key
left join d_customer on f_sales.customer_key = d_customer.customer_key
left join d_credit_card on f_sales.creditcard_key = d_credit_card.creditcard_key
left join d_address on f_sales.ship_address_key = d_address.address_key
left join d_order_status on f_sales.order_status_key = d_order_status.order_status_key
left join d_date on f_sales.order_date_key = d_date.date_key
```

In the **OBT** above, we perform `JOIN`s between the fact and dimension tables using the **surrogate keys**.

Using [`dbt_utils.star()`](https://docs.getdbt.com/blog/star-sql-love-letter), we select all columns except the surrogate key columns since the surrogate keys don't hold any meaning besides being useful for the joins.

We can then build the OBT by running `dbt run`. Your dbt DAG should now look like this:

<figure markdown>
  ![dag](./assets/dbt_dag.png)
  <figcaption>Final dbt DAG</figcaption>
</figure>

🏁 **Congratulations**, you have reached the end of this tutorial! If you want to learn more, please see the learning resources below on dimensional modeling.

## Learning resources

* [Kimball group learning resources](https://www.kimballgroup.com/data-warehouse-business-intelligence-resources/kimball-techniques/dimensional-modeling-techniques/)
* [The Data Warehouse toolkit book](https://www.kimballgroup.com/data-warehouse-business-intelligence-resources/books/data-warehouse-dw-toolkit/)
* [dbt discourse on whether dimensional modeling is still relevant](https://discourse.getdbt.com/t/is-kimball-dimensional-modeling-still-relevant-in-a-modern-data-warehouse/225)
* [dbt glossary on dimensional modeling](https://docs.getdbt.com/terms/dimensional-modeling)
