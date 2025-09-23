# :fontawesome-regular-file-code: SQL style guide

ANSI SQL represents the basis for all SQL dialects.
The differences between the dialects are mostly minimal, but
have a serious effect on the code interpretation of the compiler and the
human reader. We as a team work in the environment of [databricks-SQL](https://www.getdbt.com/) (Alias für SparkSQL).
To develop in a common "coding style" for this dialect, we have to commit ourselves.
We expect that the style presented in this Guide will be used in development. For support we make use of a [linter](https://de.wikipedia.org/wiki/Lint_(Programmierwerkzeug)).
more accurate: [SQL-Fluff](https://www.sqlfluff.com/)

!!! note
    The goal of the SQL convention is to develop uniform code across authors.

## SQLFluff

We use [SQL-Fluff](https://www.sqlfluff.com/), to check the basic
structure and style of the `SQL` code written by us in a kind of
handshake by the linter to be able to correct convention violations. SQLFluff supports us at comply
SQL conventions and can be seen as a machine review partner, which can make suggestions for improvements.

```sql
select
    this_column
    , my_table.THAT_COLUMN as this_name
    , some_number*10 as a_bigger_number
from my_table
```

![code-snippet](./assets/sqlfluff.png)

SQLFluff uses
[sqlfluff-templater-dbt](https://pypi.org/project/sqlfluff-templater-dbt/) for the linting process.
It can be used with the following command:

``` java
sqlfluff lint models/path/to/file/file-to-lint.sql
```

The command to lint the files:

``` java
sqlfluff lint $(dbt list --model model_name --output path)
```

!!! info
    SQLFluff contains a `sqlfluff fix` command which fixes rule violations **automatically** if possible.
    But not all rule violations can be fixed automatically.
    Therefore you should use the command `sqlfluff lint` command after using the `fix` command,
    to make sure that all rule violations have been fixed.

### Configuration

In most points, we follow the [guidelines](https://docs.sqlfluff.com/en/stable/configuration.html#default-configuration) set up by SQLFluff.
In a few cases we deviate from them. In the following we go into these [Rules Reference — SQLFluff 2.1.1 documentation](https://docs.sqlfluff.com/en/stable/rules.html)
and show how the configuration has to look like.

#### Deviations from the standard configuration

- **Rule_L010** – We write SQL keywords `small` [Why lowercase?](https://docs.sqlfmt.com/style/#why-lowercase)

- **Rule_L016** – We do not currently define a specific line length.

- **Rule_L028** – See here: [SQLFluff @ GitHub](https://github.com/sqlfluff/sqlfluff/issues/4346)

## General guideline

- DRY - Do not repeat yourself! Code that is used multiple times should be moved to jinja statements or macros.

- Stay consistent in your development. Even if you are not sure
    how it's best to do it, you should do it the same way throughout your code,
    because it makes it easier to read the code and make changes as needed.

### Comments

Comments should enhance the **readability** and **understandability** of the code. Use
simple  and clear language. Be brief but informative. Avoid over-explaining. Only
comment on **complex logic**, non-obvious decisions, or anything that might confuse
someone else (or yourself) in the future.

If you find that your inline SQL comments are out of control, less searchable and
readable, that's a sign that you should rely more heavily on [`dbt docs`](https://docs.getdbt.com/reference/resource-properties/description#use-some-markdown-in-a-description)
and [**:simple-markdown: Markdown**](https://docs.getdbt.com/reference/resource-properties/description#use-a-docs-block-in-a-description)
in your dbt project.

🤛 A good **rule of thumb** is, that the reviewer hast to understand the code in the review
process. If specific functionality is not understandable in the code, it should be
commented on.

#### Types of Comments

* **Single**-Line Comments: Use `--` for comments on a single line.
* **Multi**-Line Comments: Use `/* ... */` for longer explanations that span multiple
  lines.

#### Best Practices

* **Above Complex Queries**: Explain the purpose and logic behind complicated queries or
  subqueries
    _(yep, just an example.. this isn't quite complex.)_.
    ```sql
        -- Summarizing total sales by region and month
        select region, sum(sales) as total_sales
        from sales_data
        where sale_date between '2024-01-01' and '2024-01-31'
        group by region;
    ```

* **Inside Query Blocks**: Clarify any non-obvious conditions, joins, or calculations.
    ```sql
        select
            customer_id,
            order_total,
            /* calculate discount based on the customer loyalty level */
            case
                when loyalty_level = 'Gold' then order_total * 0.9
                else order_total
            end as discounted_total
        from orders;
    ```

* **Avoid Obvious Comments**: Do not comment on what is obvious from the SQL syntax
  itself.
    ```sql
        select * from users; -- Selects all columns from the users table
    ```

* **Use TODO Comments**: If further work is needed or known issues exist, mark them
  clearly. Also have a look into [**Better Comments**](https://www.google.com/search?q=better+comments&client=safari&sca_esv=8f49df3e5247a172&sca_upv=1&rls=en&sxsrf=ADLYWII0Yml5T5oULckHq0Qtf0mtI8u_XA%3A1724315173593&ei=JfbGZq-AJOn87_UPqafKmQ0&ved=0ahUKEwjvppzLloiIAxVp_rsIHamTMtMQ4dUDCA8&uact=5&oq=better+comments&gs_lp=Egxnd3Mtd2l6LXNlcnAiD2JldHRlciBjb21tZW50czIKEAAYgAQYFBiHAjIFEAAYgAQyCBAAGIAEGMsBMggQABiABBjLATIIEAAYgAQYywEyCBAAGIAEGMsBMggQABiABBjLATIIEAAYgAQYywEyCBAAGIAEGMsBMggQABiABBjLAUi9ClDiA1joCXABeAGQAQCYAXSgAbQGqgEDNy4yuAEDyAEA-AEBmAIJoAKUBsICChAAGLADGNYEGEfCAgsQLhiABBixAxiDAcICChAAGIAEGEMYigXCAhoQLhiABBixAxiDARiXBRjcBBjeBBjgBNgBAcICCxAuGIAEGNEDGMcBwgIREC4YgAQYsQMY0QMYgwEYxwHCAgsQLhiABBjHARivAcICDhAuGIAEGMcBGMsBGK8BmAMAiAYBkAYIugYGCAEQARgUkgcDNS40oAfXTg&sclient=gws-wiz-serp) :material-microsoft-visual-studio-code: VS Code extension. 👀
    ```sql
        -- TODO: Optimize this query for large datasets
    ```

!!! bug "Don't use "Start of Scripts" comments anymore."

    In the past, we have usually documented detailed changelogs and step-by-step
    descriptions of how individual CTEs work at the start of each **:simple-dbt: dbt**
    model. **This is no longer necessary. 🚩**

    ```sql
        /*
        #------------------------------------------------------------------------------
        # Created by:             Holger Liebig
        # Creation date:          28.06.2024
        # Last modified by:       Holger Liebig
        # Modification date:      20.08.2024
        #
        #
        # Change history:
        # hl 10.07.2024 - Change sort order of columns
        # hl 20.08.2024 - Change _inserted_at from _fivetran_synced to loaded_at
        #
        #
        # Interface:
        #     SOURCE         stg_prd.emarsys_prd_XX_editable_dataset.email_bounces
        # Description:
        #     Union data from all email_bounces tables under the schemas
        #     emarsys_prd_XX_editable_dataset, where XX represents each country that
        #     provides data for that table
        #------------------------------------------------------------------------------
        # Steps:
        #    1.) CTE union_tables: Generate the total view by "union all" all country
        #                          versions of that email_bounces table
        #    2.) CTE final:        Use loaded_at as _inserted_at. Deduplicate
        #                          by key + _inserted_at
        #------------------------------------------------------------------------------
        */

    ```

    We use **:simple-git: Git** for version management and for tracking changes in our
    code as well as **pull requests** for descriptions of the changes, so this approach
    is obsolete and can be deleted from all models.

### Naming conventions

- An ambiguous field name such as `id`, `name`, or `type` should be
    always be preceded by what it identifies or names:

    ``` java
    -- Preferred
      select
          id    as account_id,
          name  as account_name,
          type  as account_type,
          ...

      -- vs

      -- Not preferred
      select
          id,
          name,
          type,
          ...
    ```

- All fields and variables should be written in [`snake_case`](https://en.wikipedia.org/wiki/Snake_case)

    ``` java
    -- Preferred
      select
          dvcecreatedtstamp as device_created_timestamp
          ...

      -- vs

      -- Not Preferred
      select
          dvcecreatedtstamp as DeviceCreatedTimestamp
          ...
    ```

- Boolean fields should start with prefix `has_`, `is_` in the name:

    ``` java
      -- Preferred
      select
          deleted as is_deleted,
          sla     as has_sla
          ...

      -- vs

      -- Not Preferred
      select
          deleted,
          sla,
          ...
    ```

- Timestamps should end with postfix `_at` and should always be in UTC.
    Otherwise with `_at_cet` .

- Dates should end with `_date`.

    ``` java
    select
          original_at,                                        -- 2020-01-15 12:15:00.00
          original_date,                                      -- 2020-01-15
          date_trunc('month',original_date) as original_month -- 2020-01-01
          ...
    ```
- Technical columns should begin with `_`. Exception are already existing dbt columns (dbt_invocation_id, dbt_valid_from, dbt_valid_to).

    ``` java
    select
          _dbt_inserted_at,
          _inserted_at,
          _batch_id,
          _tablename_sk,
          ...
    ```
    
### Common Table Expressions (CTEs)

- Prefer CTEs to subqueries, because CTEs improve the readability of SQL
    and are more powerful. - [CTEs versus Subqueries](https://www.alisa-in.tech/post/2019-10-02-ctes/)

- CTEs should be placed at the beginning of the query.

    ``` java
    -- preferred
      with important_list as (

          select distinct
              specific_column
          from other_table
          where specific_column != 'foo'

      )

      select
          primary_table.column_1,
          primary_table.column_2
      from primary_table
      inner join important_list
          on primary_table.column_3 = important_list.specific_column

      -- vs

      -- not preferred
      select
          primary_table.column_1,
          primary_table.column_2
      from primary_table
      where primary_table.column_3 in (
          select distinct specific_column
          from other_table
          where specific_column != 'foo')
    ```
