# :material-domino-mask: Dynamic Data Masking

!!! warning ""

    **:material-progress-alert:** This feature is currently **in development** (*WIP*). We plan to release in the *coming weeks* – by the end of March at the latest (**Q1/25**).

    See [**How do RBAC and PII work together?**](rbac.md#how-do-rbac-and-pii-work-together) for a short explanation.


This document outlines how we leverage Snowflake's Dynamic Data Masking (DDM) and Row Access Policies to pseudonymize and anonymize sensitive and ho we make use of it within our dbt project.  We'll cover the core functionality of these two concepts in Snowflake and how we've integrated it into our workflow using the macros.

## Understanding Snowflake Dynamic Data Masking
DDM is a powerful security feature within Snowflake that allows us to control access to sensitive data at the column level. We determine data visibility based on the user's assigned role. Instead of permanently altering the underlying data, DDM masks data "on-the-fly" during query execution. This means the actual data remains intact, but users with insufficient privileges only see a masked version.

### Masking Policies
DDM relies on masking policies to transform data on retrieval.  These policies, defined using SQL logic, take the original data and produce the masked output. The transformations can be as simple as replacing the entire value with asterisks or as complex as partial string masking or other sophisticated techniques.

Here is a simple example of how to create a masking policy

```sql
CREATE MASKING POLICY mask_credit_card AS (val VARCHAR) 
RETURNS VARCHAR ->
CASE 
	WHEN CURRENT_ROLE() IN ('ADMIN', 'FINANCE_TEAM') THEN val
	ELSE 'XXXX-XXXX-XXXX-XXXX'
END;
```

!!! warning 
    Snowflake does not support different input and output data types in masking policies. Although the data type of the column to which this policy is applied in a next step must be a VARCHAR

The masking policy is then applied to the credit_card_number column using the following query.

```sql
ALTER TABLE customers 
MODIFY COLUMN credit_card_number 
SET MASKING POLICY mask_credit_card;
```

The following masking policy ensures that only users with the ADMIN or FINANCE_TEAM role can see the actual values in the credit_card_number column (which is of type VARCHAR). All other users will see a fully masked value (XXXX-XXXX-XXXX-XXXX).

For more detailed documentation and examples click [here](https://docs.snowflake.com/en/user-guide/security-column-ddm-use). This section has demonstrated the basic functionalities of DDM to prepare you for working with the masking macros, which will be discussed in more detail.


## Understanding Snowflake row access policies
Snowflake employs row access policies to enforce granular, row-level security. These policies, ranging from straightforward role-based restrictions to intricate mapping table evaluations, dictate the rows surfaced in query results. They achieve dynamic filtering based on user roles, ensuring data integrity by leaving the underlying data unchanged. This mechanism guarantees that users are presented only with authorized data.

## Row Access Policies
Row access policies govern data visibility at the row level by dynamically filtering query results based on specified conditions. They act as a real-time gatekeeper, restricting the rows returned by data manipulation language (DML) statements—SELECT, UPDATE, DELETE, and MERGE—ensuring that data access aligns with defined security protocols.

Here is a simple example of how to create a row access policy and apply this to a column

```sql
CREATE OR REPLACE ROW ACCESS POLICY country_row_access_policy
  AS (country VARCHAR)
  RETURNS BOOLEAN ->
    CASE
      WHEN SPLIT_PART(CURRENT_ROLE(), '_', -2) = 'US' AND country = 'US' THEN TRUE
      WHEN SPLIT_PART(CURRENT_ROLE(), '_', -2) = 'DE' AND country = 'DE' THEN TRUE
      ELSE FALSE
    END;

ALTER TABLE sales APPLY ROW ACCESS POLICY country_row_access_policy ON (country);
```

This example creates a row access policy, country_row_access_policy, that filters sales table rows based on the user's role and the country column. If the second-to-last part of the user's role (extracted using SPLIT_PART) matches the country in the row, access is granted; otherwise, it's denied. Specifically, users with roles like `'DATA_US_ANALYST'` can only see `'US'` sales, and `'DATA_DE_ANALYST'` can only see `'DE'` sales.


## Streamlining Snowflake Data Masking with dbt

Managing data masking policies in Snowflake can become complex, especially in larger dbt projects. The dbt_snow_mask package simplifies this process, providing a clean and efficient way to define, apply, reuse, and manage masking policies using [dbt meta](https://docs.getdbt.com/reference/resource-configs/meta) 
We've adapted macros from the dbt_snow_mask package and extended them with macros for applying row access policies, as well as a macro capable of both applying and unapplying masking and row access policies to specific models. This significantly simplifies policy management and eliminates the need for the original dbt_snow_mask package
Therefore, you likely won't need to install the package yourself.


### Creating (Re)usable Masking and Row Access Policies with Macros
To streamline the implementation of consistent data masking within our dbt project, we utilize dbt macros. These macros contain the SQL logic needed to create the actual masking and row access policies. You have to store these macros in a dedicated folder within your dbt project, usually under `/macros/snow-mask-ddl`. These policies are automatically created and applied during the cd_qa and cd_prd pipelines when set as meta tags in column definitions. This will be explained later on.

```sql
{% macro create_masking_policy_mp_encrypt_pii_varchar(node_database,node_schema) %}
CREATE MASKING POLICY IF NOT EXISTS {{node_database}}.{{node_schema}}.mp_encrypt_pii_varchar AS (val varchar) 
  RETURNS varchar ->
      CASE
        WHEN current_role() LIKE '%_PI%'
          OR split_part(current_role(), '_', 1) IN ('S')
          OR current_role() IN ('ACCOUNTADMIN') 
        THEN val
        ELSE regexp_replace(regexp_replace(val, '[0-9]', '9'), '[a-zA-Z]', 'x')
      END
{% endmacro %}
```

```sql
{% macro create_row_access_policy_country_row_access_policy(node_database,node_schema) %}

CREATE ROW ACCESS POLICY IF NOT EXISTS {{node_database}}.{{node_schema}}.country_row_access_policy
  AS (val VARCHAR)
  RETURNS BOOLEAN ->
    CASE
        WHEN current_role() LIKE '%_PI%'
          OR split_part(current_role(), '_', 1) IN ('S')
          OR current_role() IN ('ACCOUNTADMIN')
        THEN val
        ELSE regexp_replace(regexp_replace(val, '[0-9]', '9'), '[a-zA-Z]', 'x')
      END

{% endmacro %}

```

A crucial convention for these macros is their naming. New macro files must be named following the pattern `create_masking_policy_<masking-policy-name>.sql` (e.g., mp_encrypt_pii_varchar) or `create_row_access_policy_<row-access-policy-name>.sql` (e.g., country_row_access_policy) for the system to recognize and utilize them. This standardized naming convention is essential for the proper functioning of the macros and ensures that your policies are correctly applied. For masking policies, it's equally important that the input data type of the masking policy macro matches its output data type. This consistency ensures proper data handling and prevents unexpected errors when the policy is applied.

The role-checking logic within the first macro, specifically the `case when current_role() like '%_PI%' or split_part(current_role(), '_', 1) in ('S') or current_role() in ('ACCOUNTADMIN')` clause, can be reused across multiple masking policy macros.  This allows you to enforce a consistent access control mechanism: ensuring that users with roles ending in NO have no access to data in its clear, unmasked format.
This second dbt macro demonstrates the integration of the previously described row access policy via a dbt macro.


### Applying Masking Policies to Models

To apply masking or row access policies in the dbt project, first define the policy in the `snow-mask-ddl` folder. Then, associate the policy with the target column in your source.yml, models.yml, or snapshots.yml file using the `meta` tag. The following YAML configures a dbt customer model with data security policies. The email column applies the mp_encrypt_pii_varchar masking policy, masking email data. The country column applies the country_row_access_policy row access policy, controlling row visibility based on country. 

``` bash linenums="1"
models:
  - name: customer
    columns:
      - name: email
        meta:
          masking_policy: mp_encrypt_pii_varchar
      - name: country
        meta:
          row_access_policy: country_row_access_policy
```

!!! warning "Column Type Handling"
    The email column must be of VARCHAR data type, as the mp_encrypt_pii_varchar masking policy is designed for VARCHAR strings.

To ensure consistent masking and row access policy application, the dbt_project.yml must include a post-hook within the corresponding schema configuration that conditionally executes the `apply_row_access_policy()` and `apply_masking_policy()` macros for all targets.

The polices for our `qa` and `prd` environments are created within in the `cd_qa` respectively `cd_prod` pipeline.

!!! warning "Remove old policies before applying new ones"
    Always unapply existing policies before merging or applying new ones—either by using the CLI command (as described in a later section of this documentation) or by having an ACCOUNTADMIN remove them directly in Snowflake.
    Failing to do so may result in errors when deploying updated policies.


For the `dev`, `pr`, and `pre_prod` targets, the policies are also created within the post-hook. In these environments, the policies are stored directly within the respective schema. This approach allows us to treat each schema as its own isolated environment, preventing dependencies between them.


!!! warning "Possible Errors"
    If a policy is modified and a model that is still linked to the old policy is run, errors may occur. This is because the old policy must be removed before a new policy can be applied.
    One way to handle this is to run the model with a `--full-refresh`.
    Alternatively, you can manually remove the policy using the following command:
      ```sql
        ALTER TABLE DEVELOPMENT.DBT_<NAME>.<TABLE> ALTER <column> UNSET MASKING POLICY;
      ```

The `dbt_project.yaml` also includes project variables which are used by the different macros within the `dbt_snow_mask folder`.

  * `use_force_applying_masking_policy`: This setting ensures masking policies remain active, protecting sensitive data even when moved between databases or schemas.
  * `use_common_masking_policy_db`: Flag to enable the usage of a common db/schema for all masking policies. Valid values are “True” OR "False".
  * `create_masking_policy_schema`: Specifies whether to apply a row_access_policy or a masking_policy.
  * `common_masking_policy_db`: The database name for creating masking policies.
  * `common_masking_policy_schema`: The schema name for creating masking policies.

This is how these variables are defined in our `dbt-project.yaml`.

```bash linenums="1"
    use_force_applying_masking_policy: "True"
    use_common_masking_policy_db: |
      {%- if target.name == "prd" or target.name == "qa" -%} "True"
      {%- else -%} "False"
      {%- endif -%}
    create_masking_policy_schema: |
      {%- if target.name == "prd" or target.name == "qa" -%} "True"
      {%- else -%} "False"
      {%- endif -%}
    common_masking_policy_db: |
      {%- if target.name == "prd" -%} maintenance_prd
      {%- elif target.name == "qa" -%} maintenance_qa
      {%- endif -%}
    common_masking_policy_schema: |
      {%- if target.name == "prd" -%} masking_policy_prd
      {%- elif target.name == "qa" -%} masking_policy_qa
      {%- endif -%}

```


``` bash linenums="1"
sales:
    +schema: sales
    +post_hook: |
          {%- if target.name == "pr" or target.name == "dev" or target.name == "preprd" -%}
            {{ create_masking_policy('models') }}
            {{ create_masking_policy('sources') }}
          {%- endif -%}
          {{ apply_masking_policy() }}
          {{ apply_row_access_policy() }}
```

Policy removal is achieved by using a post-hook that calls the unapply_row_access_policy() and unapply_masking_policy() macros.

``` bash linenums="1"
sales:
    +schema: sales
    +post_hook: |
      {%- if target.name == "prd" or target.name == "qa" -%}
        "{{ unapply_row_access_policy() }}"
        "{{ unapply_masking_policy() }}"
      {%- endif -%}
```


To streamline the management of masking and row access policies within a dbt project, the apply_masking_policy_list_for_defined_models.sql macro is implemented. This macro enables the targeted application or removal of policies on specific models, eliminating the reliance on post-hooks.

Policy application or removal is executed via the `dbt run-operation apply_masking_policy_list_for_defined_models` command, with actions controlled by arguments. These arguments include:

* `meta_key`: Specifies whether to apply a row_access_policy or a masking_policy.
* `resource_names`: A list of models to which the policies should be applied or from which they should be removed.
* `operation_type`: Indicates whether to apply or unapply the policies.

A typical invocation might resemble:

* `dbt run-operation apply_masking_policy_list_for_defined_models --args '{"meta_key":"masking_policy", "resource_names":["model1", "model2"], "operation_type":"apply"}'`


!!! info "Masking Policy to apply Policies within JSON-Columns"
    The function masks `snow-mask-udf/create_mask_json_with_python_udf.sql` is used by the policy `snow-mask-ddl/create_masking_policy_mp_encrypt_pii_json_data_mask_strict_usage.sql` to identify fields in a JSON object witch should be replaced their values with `*** Masked Values ***`

    To mask additional fields, simply add their names to the `masking_columns set` inside the function, for example:
    ```python
    masking_columns = {
        'Address', 'Addresses', 'Email', 'Emails', 'Gender',
        'Birthdate', 'FirstName', 'LastName', 'Salutation', 'Phones', 'EmailAddress'
    }
    ```
    Once your changes are merged, the updated function will be deployed and used by the policies.