# :material-lock-open: Role-based Access Control (RBAC)

## :simple-snowflake: Snowflake Access control framework

!!! tip "Please take a look at the official documentation."

    This is **not** intended to provide a detailed documentation of all functional possibilities for securing objects in **:simple-snowflake: Snowflake** - the documentation itself provides sufficient material for this.

    Rather, the aim is to show how we implement the DOUGLAS-specific requirements for scalable and maintainable access control within the team using the given concepts.

**:simple-snowflake:** Snowflake’s approach to access control combines aspects from both of the following models:

* **Discretionary Access Control** *(DAC)*: Each object has an owner, who can in turn grant access to that object.
* **Role-based Access Control** *(RBAC)*: Access privileges are assigned to roles, which are in turn assigned to users.

<figure markdown>
  ![Snowflake Access control framework](./assets/access-control-relationships.png)
  <figcaption></figcaption>
</figure>

The key concepts to understanding access control in Snowflake are:

* **:fontawesome-regular-user: User**: A user identity recognized by Snowflake, whether associated with a person or program.
* **:octicons-database-16: (Securable) Object**: An entity (i.e. table, view, database) to which access can be granted. Unless allowed by a grant, access is denied.
* **:material-drama-masks: Role**: An entity to which privileges can be granted. Roles are in turn assigned to users. Note that roles can also be assigned to other roles, creating a role hierarchy.
* **:simple-openaccess: Privilege**: A defined level of access to an object. Multiple distinct privileges may be used to control the granularity of access granted.

In short, as **:simple-snowflake: Snowflake** summarises it:

> Privileges are granted to roles, and roles are granted to users, to specify the operations that the users can perform on objects in the system.

In this operating model, access to securable objects is allowed via privileges assigned to roles, which are in turn assigned to users or other roles. Granting a role to another role creates a **role hierarchy**. In addition, each securable object has an owner that can grant access to other roles.

## :material-robot: Titan ([`titan`](https://github.com/Titan-Systems/titan)) for RBAC management

For provisioning, deploying, and securing resources in Snowflake we use **:material-robot: Titan** ([`titan`](https://github.com/Titan-Systems/titan)) which aims to help us maintaining and scaling our RBAC approach.

The current RBAC configuration can be found in the :material-microsoft-azure-devops: Azure DevOps repository `Dbt` in the folder [`titan`](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=/titan).

!!! danger "Current `run_mode` for applying RBAC configuration using Titan"

    ==As of 2024-01-24==, we apply the RBAC configuration with the [`create-or-update`](https://titan-core.gitbook.io/titan-core/blueprint#blueprint-parameters) mode. This means that resources in Snowflake are only created or updated, but **never** deleted.

    When using [`sync`](https://titan-core.gitbook.io/titan-core/blueprint#blueprint-parameters) mode, any resources that are not (yet) defined in the `.yml` configurations in the `./titan` folder would be automatically deleted in the Snowflake tenant, if present. Titan will update Snowflake to match the blueprint exactly. We want to prevent this from happening, as not all resources are currently managed entirely by Titan.

    **:exclamation: This is actually a very big limitation.** As a consequence, this also means that changes in the Titan code - e.g. renaming or deleting a role - will very likely **not** result in the old (renamed) role being deleted. We *plan* to switch to [`sync`](https://titan-core.gitbook.io/titan-core/blueprint#blueprint-parameters) mode in the course of 2025.

### Why are we doing this?

We learnt the hard way that managing roles and privileges via the user interface in :simple-snowflake: Snowflake and individual SQL scripts across different team members inevitably leads to chaos and potential security vulnerabilities in the medium term, as the auditability of these is insufficiently guaranteed.

Accordingly, essential securable objects, in particular databases, warehouses, roles and privileges are now managed using **:material-robot: Titan**, which run through our regular development workflow with [**:octicons-git-pull-request-16: Pull Request**](../howto/pr.md), are recorded in **:simple-git: Git** in a traceable manner and are deployed using our [**:material-microsoft-azure-devops: CI/CD pipelines**](../devops/ci_cd.md).

The ultimate goal is to enable **every developer** to make necessary changes to access privileges *end-to-end* in the same [**:octicons-git-pull-request-16: Pull Request**](../howto/pr.md) with other development efforts without asking special team members with elevated rights to add new privileges before merging.. At the same time, the necessary PR review ensures that any modifications to the RBAC go through the regular review process – see also [**Titan in CI/CD**](#titan-in-cicd).

## Aligning object access with business functions

We are taking advantage of role hierarchies to align access to database objects with business functions in our organization. In a role hierarchy, roles are granted to other roles to form an **inheritance relationship**. Permissions granted to roles at a lower level are inherited by roles at a higher level.

For optimal flexibility in controlling access to database objects, we use a combination of object access roles with different permissions on objects and assign them as appropriate to functional roles:

* We grant permissions on database objects or account objects (such as warehouses) to **access roles**.
* We grant access roles to **functional roles** to create a **role hierarchy**. These roles correspond to the business functions of in organization (e.g. `ANALYSTS`) and serve as a catch-all for any access roles required for these functions.

!!! tip "Granting functional to another functional role"

    When appropriate (*use with caution*), we grant lower-level functional roles to higher-level functional roles in a parent-child relationship where the parent roles map to business functions that should subsume the permissions of the child roles.

Following best practices for role hierarchies, we grant the highest-level functional roles in a role hierarchy to the system administrator (`SYSADMIN`) role. System administrators can then grant privileges on database objects to any roles in this hierarchy.

!!! note "No technical difference between role types"

    There is no technical difference between an object access role and a functional role in Snowflake. The difference is in how they are used logically to assemble and assign sets of permissions to groups of users.

## Access, Functional and Service Roles

We are defining roles based on their **intent**. There are 3 types of roles that we use in our project – [**Access Roles**](#access-roles), [**Functional Roles**](#functional-roles) and [**Service Roles**](#service-roles).

<figure markdown>
  ![Role types](./assets/rbac_role_types.png)
  <figcaption></figcaption>
</figure>

### Access roles
**Access Roles** are created to ensure different levels of access to databases and database objects. We see them as the low-level building blocks for our role hierarchy.

By default we create **two** access roles for each existing database:

* **READ ONLY** (`_RO`): grants `USAGE`, `SELECT` and `REFERENCES` privileges to all current and [**future**](https://docs.snowflake.com/en/sql-reference/sql/grant-privilege#future-grants-on-database-or-schema-objects) schemas, tables and views in the database.

* **READ/WRITE** (`_RW`): grants `USAGE`, `SELECT`, `REFERENCES`, `INSERT`, `UPDATE`, `TRUNCATE` and `DELETE` operations on all current and [**future**](https://docs.snowflake.com/en/sql-reference/sql/grant-privilege#future-grants-on-database-or-schema-objects) tables and views in the database. In addition, this role grants `CREATE TABLE`, `CREATE VIEW` and `CREATE SCHEMA` on all current and [**future**](https://docs.snowflake.com/en/sql-reference/sql/grant-privilege#future-grants-on-database-or-schema-objects) objects in the database.

!!! example "Naming convention for Access Roles"

    The **naming convention** for labelling an Access Role (e.g. `A_QA_CDW_RO`) consists of the following four components:

    * `A` to identify the role as an Access Role
    * the [**:fontawesome-solid-earth-europe: Technical Environment**](envs.md) (e.g. `QA` or `PRD`)
    * the [**:fontawesome-solid-warehouse: Information Architecture environment**](../modelling/enterprise_data_model.md) (e.g. `CDW` or `DL`)
    * the access restriction (`RO` or `RW`)

The owner of the access roles is always `SYSADMIN`. This is technically implemented using [`grants_on_all`](https://titan-core.gitbook.io/titan-core/resources/grant_on_all) and [`future_grants`](https://titan-core.gitbook.io/titan-core/resources/future_grant) resources.

!!! bug "`grant_on_all` keeps adding new resources."

    Until the [**:simple-github: Github issue #113**](https://github.com/Titan-Systems/titan/issues/113) is resolved, the `grants_on_all` resources are commented out in code, as they are always recognised as a change during deployment using `titan apply` and recreated accordingly.

    This is technically unproblematic, but means that every :octicons-git-pull-request-16: Pull Request - even without changes to the RBAC - leads to approval loops that potentially delay a merge unnecessarily.

### Functional roles
Functional Roles are granted to Snowflake users, and levels of access are controlled by granting the required Access Roles to them ultimately building a role hierarchy. Functional Roles are designed to be aligned with business functions. We build them according to our actual needs, using the Access Roles as building blocks and always keeping the *Principle of Least Privilege* in mind.

At the moment, we only use basically *three distinctions* of Functional Roles - **PUBLIC**, **DEVELOPER** and **ANALYST** - roughly summarised:

  * The **PUBLIC** (`F_PUBLIC`) has **READ ONLY** (`_RO`) access privileges to all *production* [**Data Mart**](../modelling/dm.md) and [**Core Data Warehouse**](../modelling/cdw.md) databases in Snowflake. This is the **standard role** given to everyone with a Snowflake account.
  * The **DEVELOPER** (`F_DEVELOPER`) has **READ ONLY** (`_RO`) access privileges to all databases in Snowflake - regardless of the [**:fontawesome-solid-earth-europe: Technical Environments**](envs.md) (e.g. `QA` or `PRD`) or the [**:fontawesome-solid-warehouse: Information Architecture environment**](../modelling/enterprise_data_model.md) (e.g. `CDW` or `DL`). In addition, the function role `F_DEVELOPER` has **READ/WRITE** authorisations for the entire `DEVELOPMENT` database.
  * The **ANALYST** (e.g. `F_ANALYST_CRM_HQ_NO`) has **READ ONLY** (`_RO`) access privileges to all [**Data Mart**](../modelling/dm.md) and [**Core Data Warehouse**](../modelling/cdw.md) databases in Snowflake - regardless of the [**:fontawesome-solid-earth-europe: Technical Environments**](envs.md) (e.g. `QA` or `PRD`).

    !!! info "Privileges on `SANDBOX` schema for _Functional Roles_"

        Each _Functional Role_ has **`CREATE TABLE`**/**`CREATE VIEW`** privileges to the `SANDBOX` schema within the associated [**Data Marts**](../modelling/dm.md).

        Only the `OWNER` of an object – basically the _Functional Role_ which created it – is allowed to `UPDATE`, `INSERT` or `TRUNCATE` the object. This deliberately means that Italian colleagues, for example, cannot change objects belonging to Polish colleagues.

!!! example "Naming convention for Functional Roles"

    The **naming convention** for labelling a Functional Role (e.g. `F_ANALYST_CRM_HQ_NO`) consists of the following five components:

    * `F` to identify the role as a Functional Role
    * a "*broad*" description of the business function (e.g. `ANALYST`)
    * an associated [**Data Mart**](../modelling/dm.md), (e.g. `CRM`) – associated with **WRITE** privileges to the `SANDBOX` schema within this [**Data Marts**](../modelling/dm.md)
    * a [**ISO-3166 ALPHA-2** country code](https://de.wikipedia.org/wiki/ISO-3166-1-Kodierliste) to differentiate between individual countries (e.g. `HQ` or `DE`) – also see [*Why do we have country specific roles?*](#why-do-we-have-country-specific-roles)
    * Permission syntax for [**:material-domino-mask: Dynamic Data Masking**](../devops/masking.md) (e.g. `NO` or `PI`)

A list of all available Functional Roles can be found in [`global_func_roles.yml`](https://dev.azure.com/dglecom/DataHub/_git/Dbt?version=GBqa&path=%2Ftitan%2Fglobal_func_roles.yml).

### Service roles
Service Roles work the exact same way as Functional Roles, with the only difference that they are destined for Services and not for end (human) users. These can be used by third-party tools, like BI and dashboard platforms, or any other SaaS that requires access to database objects in Snowflake (i.e. :simple-prefect: `prefect` or :simple-dbt: `dbt`).

!!! example "Naming convention for Service Roles"

    The **naming convention** for labelling a Service Role (e.g. `S_PRD_DBT`) consists of the following three components:

    * `S` to identify the role as a Service Role
    * the [**:fontawesome-solid-earth-europe: Technical Environment**](envs.md) (e.g. `QA` or `PRD`)
    * the name of the service/third party tool (e.g. `PREFECT` or `DBT`)

These roles are designed to restrict access to a specific [**:fontawesome-solid-earth-europe: Technical Environment**](envs.md). As the lineage of our :simple-dbt:`dbt` data pipelines are mostly based on tables from the [`STG_PRD` database](../modelling/stg.md), this database is included in all `dbt`-specific Service Roles.

## Databases under Titan management
Currently, not every database in our :simple-snowflake: Snowflake tenant is managed by :material-robot: Titan ([`titan`](https://github.com/Titan-Systems/titan)), but only those that will be used in the future. One of the consequences of this is that we are currently still using the `create-or-update` mode in Titan - see also [Titan for RBAC management](#titan-titan-for-rbac-management) for more details.

| [**:fontawesome-solid-earth-europe: Technical Environment**](envs.md) | :octicons-database-16: Databases under Titan management |
| ------------------------------------------------------| ------------------------------------ |
| [:material-dev-to: `DEV`](../devops/envs.md#development)                | STG_DEV, DEVELOPMENT |
| [:octicons-git-pull-request-16: `PR`](../devops/envs.md#pull-request)                | PULL_REQUEST |
| [:material-star-half: `PREPRD`](../devops/envs.md#pre-production)          | PRE_PROD |
| [:material-magnify-expand: `QA`](../devops/envs.md#quality-assurance)           | DL_QA, CDW_QA, MAINTENANCE_QA, DM_CIP_QA, DM_CR_QA, DM_DATASHARING_QA, DM_DIGITAL_INTELLIGENCE_QA, DM_DIGITAL_RETAIL_QA, DM_ECOM_QA, DM_EMARSYS_QA, DM_EMKT_QA, DM_MARKETING_QA, DM_PLATFORM_ENGINEERING_QA, DM_PRICING_QA |
| [:material-star: `PRD`](../devops/envs.md#production)   | STG_PRD, DL_PRD, CDW_PRD, MAINTENANCE_PRD, DM_CIP_PRD, DM_CR_PRD, DM_DATASHARING_PRD, DM_DIGITAL_INTELLIGENCE_PRD, DM_DIGITAL_RETAIL_PRD, DM_ECOM_PRD, DM_EMARSYS_PRD, DM_EMKT_PRD, DM_MARKETING_PRD, DM_PLATFORM_ENGINEERING_PRD, DM_PRICING_PRD|
| `LEGACY`                                              | CDW_COM_PRD, DM_COM_PRD, DREMIO, FRANCE_PRD, STG_FIVETRAN_DEV |

!!! bug "Legacy databases"

    We have built up technical debt in the past by not starting some :simple-dbt: `dbt` data lineages from tables in the :octicons-database-16: `STG_PRD` database as defined in our development guidelines. For this purpose, corresponding issues are written in :simple-jira: Jira under the label `info_arch_bugs`.

    These affected databases (see `LEGACY`) are also temporarily managed with Titan.

## Titan in CI/CD

When a [:octicons-git-pull-request-16: Pull Request](../howto/pr.md) is created against the [**:material-magnify-expand: QA environment**](../devops/envs.md#quality-assurance), a `titan plan` is executed within the :material-microsoft-azure-devops: CI pipeline, which compares the current resource config in `./titan` directory to the current state of :simple-snowflake: Snowflake to identify potential changes.

If changes to the configuration are detected, an approval workflow is automatically started with email notification to the addressees of the [`[DataHub]\Titan-Approvers`](https://dev.azure.com/dglecom/DataHub/_settings/permissions?subjectDescriptor=vssgp.Uy0xLTktMTU1MTM3NDI0NS0zNjg3MjcyMjg2LTI1NjIxODQ0NS0yNzI1OTM1ODAxLTEyODUzMTMyOTctMS0xMjM0MTgzODQxLTE2NTk5MTk0MzEtMzEyMjE3NTMwMC0zOTAzODU2MjMx) group, who are only authorised to in fact approve the corresponding changes. The reviewer can view the specific changes in the output of the CI pipeline and check them accordingly.

If the changes are not approved after ==**1440 minutes**== (*24 hours*), the approval workflow is cancelled and is considered **not** approved.

After the [:octicons-git-pull-request-16: Pull Request](../howto/pr.md) was finally merged into the [**:material-magnify-expand: QA environment**](../devops/envs.md#quality-assurance), a `titan apply` is automatically executed in the CD pipeline and the modified configuration is rolled out to the Snowflake tenant.

## Specific cases
### Stage/Datalake layer access for non-developers
Stage access, even if it is only READ-access, should not be granted without approval and internal discussion and consideration. 
However, there is currently one exception where access to the KAFKA schema in the STG/DL layer is provided. The reasons behind this decision are not important here, but the implementation is.

For this specific case special access roles were created that provide READ and REFERENCES grants to all tables and views in each schema (prd,qa) and USAGE to the database and schema. 

For KAFKA there are the roles A_PRD_STG_KAFKA_RO, A_DEV_STG_KAFKA_RO and A_PRD_DL_KAFKA_RO. There roles are then directly given to a new functional role F_ANALYST_KAFKA_HQ_PI. For more details see the current implementation in titan.

## Frequently Asked Questions (FAQs)
### How to get access to a specific object?
Admittedly: It's not always easy to give every person exactly the right access to the required objects - **but we promise we'll do our best.**

Basically, we want to live the **Principle Of Data Democratisation** to make working with data as easy as possible for you. On the other hand, we have to comply with the [**Principle Of Least Privilege**](https://en.wikipedia.org/wiki/Principle_of_least_privilege) in regulatory terms.

As described under [**Functional Roles**](#functional-roles), we currently differentiate between *Analysts* and *Developers*. You should already be assigned a role, which you can assume in the UI or via [`USE ROLE`](https://docs.snowflake.com/en/sql-reference/sql/use-role).

!!! tip "Missing something?"

    If you believe you do not have the correct role or require additional authorisations, open a **:simple-jira: Jira** feature request in the project [**Data Hub**](https://douglas-group.atlassian.net/jira/software/c/projects/SNFL/boards/1591/backlog) explaining your access needs.

### What happens to the old roles?
Over the next few months, we will gradually delete all roles related to [Databases under Titan management](#databases-under-titan-management) that are not part of the new RBAC concept (starting with `A_`, `F_` and `S_`).

We are trying to moderate this transition phase properly by being proactive with users of these old roles. In addition, we are already in dialogue with the main technical third parties such as **:simple-talend: Talend** or **Fivetran** in order to avoid a data outage.

### How do RBAC and PII work together?

!!! warning ""

    **:material-progress-alert:** This feature is currently **in development** (*WIP*). We plan to release in the *coming weeks* – by the end of March at the latest (**Q1/25**).

To pseudonymise and anonymise personal data in Snowflake, we use [**:material-domino-mask: Dynamic Data Masking**](masking.md).

*Dynamic Data Masking* is a Column-level Security feature that uses masking policies to selectively mask plain-text data in table and view columns **at query time**.  Depending on the masking policy conditions, the SQL execution context, and role hierarchy, **:simple-snowflake: Snowflake** query operators may see the plain-text value, a partially masked value, or a fully masked value.

Basically, **Role Based Access Control (RBAC)** and **Dynamic Data Masking** are two different technical concepts, but we combine them in a clever way: As described under [**Functional Roles**](#functional-roles), the naming convention for Functional Roles ends with a permission syntax that was established specifically for Dynamic Data Masking.

In the current stage, there are initially two distinctions: `_NO` or `_PI`.

Functional roles ending in `_NO` have **no access** to personal information, while roles ending in `_PI` are granted access to PII relevant information. This syntax can be extended and combined as required and is documented in detail under [**:material-domino-mask: Dynamic Data Masking**](masking.md).

### Why do we have country-specific roles?

!!! warning ""

    **:material-progress-alert:** This feature is currently **in development** (*WIP*). We plan to release in the *coming weeks* – by the end of March at the latest (**Q1/25**).

In order to comply with the regulatory requirements of data protection, we are required by law to **separate data and information on a country-specific basis** so that only users with the appropriate authorisation to view this country-specific data are granted access.

This separation does not only take place at database, schema and table level, but **must also be realised at row level within tables**, as there are sometimes, for example, ‘*sales tables*’ or similar that contain data from different countries.

[**:simple-snowflake: Snowflake**](https://docs.snowflake.com/en/user-guide/security-row-intro) supports **row-level security** through the use of row access policies to determine which rows to return in the query result. [**Row access policies**](https://docs.snowflake.com/en/user-guide/security-row-intro) can include conditions and functions in the policy expression to transform the data at query runtime when those conditions are met – like filtering based on the a [**ISO-3166 ALPHA-2** country code](https://de.wikipedia.org/wiki/ISO-3166-1-Kodierliste) in the [**Functional Role**](#functional-roles) name.