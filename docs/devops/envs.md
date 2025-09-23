# :fontawesome-solid-earth-europe: Technical Environments

As part of our data analytics workflow, we utilize [**:simple-dbt: data build tool**](https://docs.getdbt.com/docs/introduction) (dbt) in conjunction with **:simple-snowflake: Snowflake** to manage and transform our data. In order to ensure consistency and reliability across our development process, we have established multiple **:fontawesome-solid-earth-europe: Technical Environments**, referred to as `--targets` (1) in dbt. These technical environments, including `dev`, `pr`, `qa`, `preprd` and `prod`, serve distinct purposes in our data pipeline, from development and testing to production deployment.
{ .annotate }

1. **:simple-dbt: dbt** makes it easy to maintain separate *production* and *development* **environments** through the use of [`targets`](https://docs.getdbt.com/reference/dbt-jinja-functions/target) within a [`profile`](https://docs.getdbt.com/docs/core/connect-data-platform/profiles.yml).

This documentation provides a comprehensive overview of each environment, detailing its purpose, configuration, and best practices for usage. Understanding the role of each environment is crucial for maintaining the integrity and performance of our data models as they progress through the pipeline.

!!! info "Clarification of term «environment»"

    In our documentation, the term "**environment**" is used in two distinct contexts, which can sometimes lead to confusion. To clarify:

    * [**:fontawesome-solid-earth-europe: Technical Environments**](envs.md) ([`--targets`](https://docs.getdbt.com/reference/dbt-jinja-functions/target) in **:simple-dbt: dbt**): These refer to the different stages in our development and deployment process, such as `dev`, `qa`, and `prod`. Each technical environment corresponds to a specific configuration in [`profiles.yml`](https://docs.getdbt.com/reference/dbt-jinja-functions/profiles-yml-context), allowing us to develop, test, and deploy changes in a controlled and systematic way.
    * [**:fontawesome-solid-warehouse: Information Architecture Layers**](../modelling/enterprise_data_model.md) (also referred to as "environments"): These are the logical layers within our data architecture, such as [**staging**](../modelling/stg.md), [**data lake**](../modelling/dl.md), and [**core data warehouse**](../modelling/cdw.md). These layers represent different stages of data processing and storage within our **:simple-snowflake: Snowflake** environment, from raw data ingestion to refined, business-ready datasets.

## :material-dev-to: Development

| :simple-dbt: [`--target`](https://docs.getdbt.com/reference/dbt-jinja-functions/target)   | `dev`                                     |
| ----------------------------------------------------------------------------------------- | ----------------------------------------- |
| :material-microsoft-azure-devops: Branch                                                  | [`SNFL-XXXX`](git.md#start-a-new-feature) |
| :simple-snowflake: Database                                                               | `DEVELOPMENT`                             |
| :simple-snowflake: Role                                                                   | `F_DEVELOPER`                               |
| :simple-snowflake: Warehouse                                                              | `DEVELOPMENT`                             |

The **:material-dev-to: Development** environment is the initial stage of our workflow ("[*Start A New Feature*](git.md#start-a-new-feature)"), where each :simple-dbt: dbt developer works within their own **isolated** environment. Technically, this environment is a schema within the :simple-snowflake: Snowflake database named `DEVELOPMENT`.

In this setup ("[*How To Set Up Dev Environment*](../howto/setup.md)"), every developer has their own **dedicated schema**, allowing them to freely develop, test, and iterate on data models without impacting the work of others or the stability of [**shared environments**](https://docs.getdbt.com/docs/environments-in-dbt).This isolation ensures that changes can be made safely and independently.

!!! tip "Regularly delete your schema"

    It may be a good idea to `DELETE`/`DROP` the personal schema from time to time - for example when **starting** to develop a new feature - so that different features do not get in each other's way in terms of data.

### All tables in just one place

In this environment, all tables generated during a [`dbt run`](https://docs.getdbt.com/reference/commands/run) operation are placed into the developer's schema, regardless of any configurations specified in [`dbt_project.yml`](https://docs.getdbt.com/reference/dbt_project.yml) or [other dbt configuration file](https://docs.getdbt.com/reference/configs-and-properties). We opted for this workflow to simplify the development process. By having all tables in a single schema, developers can more easily access, inspect, and validate their data without needing to navigate across multiple databases or schemas.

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

    Please have a look into our **:material-microsoft-azure-devops: Repo** for [`generate_schema_name.sql`](https://dev.azure.com/dglecom/DataHub/_git/Dbt?version=GBprod&path=/macros/generate_schema_name.sql) and [`get_database_name.sql`](https://dev.azure.com/dglecom/DataHub/_git/Dbt?version=GBprod&path=/macros/generate_database_name.sql)

### Limiting data processing while developing

To optimize the development process, we have implemented some custom dbt macros ([`limit_data.sql`](https://dev.azure.com/dglecom/DataHub/_git/Dbt?version=GBprod&path=/macros/limit_data.sql)) that limit the amount of data processed during development.

!!! example "How do we limit data processing during development?"

    We developed several macros which basically add a conditional SQL [`LIMIT`](https://docs.snowflake.com/en/sql-reference/constructs/limit) or [`WHERE`](https://docs.snowflake.com/en/sql-reference/constructs/where) clause _like_:

    ```sql
    {%- macro limit_data_by_n_rows(column, rows=1000) -%}

        {%- if target.name in ['dev', 'pr', 'preprd'] %}
            limit {{ rows }}
        {%- endif -%}

    {%- endmacro -%}
    ```

    ⚠️ **Beware** that this behavior might need to be implemented as part of our [**backfilling** process](../modelling/backfill.md).

These macros have to be **manually** applied in the dbt models – primarily in the [**Data Lake**](../modelling/dl.md) environment – and serve two key purposes:

* **:material-clock-time-one-outline: Minimizing Feedback Loop**: By reducing the volume of data processed, developers can quickly run and test their dbt models. This shortened feedback loop allows for rapid iteration and troubleshooting, significantly speeding up the development cycle.
* **:fontawesome-solid-money-bill-1-wave: Cost Efficiency**: Processing large datasets can be resource-intensive and costly. By limiting data during development, we minimize the consumption of :simple-snowflake: Snowflake credits, ensuring that resources are used efficiently and development costs are kept under control.

This approach allows developers to work efficiently while maintaining a balance between **speed** and **cost**. The full dataset is only processed in later stages, such as [**:material-magnify-expand: Quality Assurance**](envs.md#quality-assurance) and [**:material-diamond-stone: Production**](envs.md#production).

## :octicons-git-pull-request-16: Pull Request

| :simple-dbt: [`--target`](https://docs.getdbt.com/reference/dbt-jinja-functions/target)   | `pr`                                      |
| ----------------------------------------------------------------------------------------- | ----------------------------------------- |
| :material-microsoft-azure-devops: Branch                                                  |  |
| :simple-snowflake: Database                                                               | `PULL_REQUEST`                             |
| :simple-snowflake: Role                                                                   | `S_PR_DBT`                               |
| :simple-snowflake: Warehouse                                                              | `TRANSFORMER_PR`                             |

When a developer opens a **pull request** from their feature branch against the [**`qa`**](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=%2F&version=GBprod&_a=contents) branch, an [**:material-microsoft-azure-devops: Azure Pipeline**](https://learn.microsoft.com/de-de/azure/devops/pipelines/?view=azure-devops) ([:fontawesome-solid-code:](https://dev.azure.com/dglecom/DataHub/_git/Dbt?version=GBprod&path=/.azure-pipelines/ci_qa.yml)) is triggered to create a dedicated **:octicons-git-pull-request-16: Pull Request Environment**.

This environment is crucial for ensuring that code changes are thoroughly tested and validated *before* being merged.

* [**Slim CI**](https://docs.getdbt.com/best-practices/best-practice-workflows#run-only-modified-models-to-test-changes-slim-ci): To merge code changes with confidence, we want to know that those changes will not cause breakages elsewhere in our project. For that reason, we run models and tests in this **sandboxed** environment, separated from our production data, as an automatic check in our :simple-git: Git workflow.

    At the same time, it costs time (and **:simple-snowflake: Snowflake** credits) to run and test all the models in our project. This inefficiency feels especially painful if the PR only proposes changes to a handful of models. By comparing to artifacts from the [**:material-magnify-expand: Quality Assurance**](envs.md#quality-assurance) environment, :simple-dbt: `dbt` can determine which models are modified and build them on top of of their unmodified parents – see more in [**:octicons-gear-16: CI/CD**](ci_cd.md).

* **Dedicated :simple-snowflake: Snowflake Schema**: The Azure pipeline dynamically creates a Snowflake schema specifically for this pull request. All dbt models are built within this ***temporary*** schema, and as in the [**:material-dev-to: Development**](envs.md#development) environment, only a **limited** amount of data is processed. This approach ensures that the feedback loop remains short and resource usage remains efficient.

    !!! note "Naming convention for :octicons-git-pull-request-16: Pull Request schema "

        The schema will be named `pr_qa_{{ env_var('SYSTEM_PULLREQUEST_PULLREQUESTID') }}` where the environment variable ([`env_var()`](https://docs.getdbt.com/reference/dbt-jinja-functions/env_var)) is and Azure DevOps prefefined system variable [`System.PullRequest.PullRequestNumber`](https://learn.microsoft.com/en-us/azure/devops/pipelines/build/variables?view=azure-devops&tabs=yaml#system-variables-devops-services) meaning the number of the pull request that caused this build.

        This naming convention is configured in [`profiles.yml`](https://dev.azure.com/dglecom/DataHub/_git/Dbt?version=GBprod&path=/.azure-pipelines/config/profiles.yml).

* **Shared Validation**: This environment allows both the developer and the reviewer to access and inspect the actual data generated by the dbt models in a shared, isolated environment. The reviewer can validate the data transformations and ensure that the feature behaves as expected before approving the pull request.
* **Schema Cleanup**: Once the pull request is merged, the temporary schema is automatically deleted, keeping the Snowflake environment clean and uncluttered.

## :material-magnify-expand: Quality Assurance

| :simple-dbt: [`--target`](https://docs.getdbt.com/reference/dbt-jinja-functions/target)   | `qa`                                     |
| ----------------------------------------------------------------------------------------- | ----------------------------------------- |
| :material-microsoft-azure-devops: Branch                                                  | [`qa`](git.md#start-a-new-feature) |
| :simple-snowflake: Database                                                               | `[ENV]_QA`, e.g. `DL_QA`                             |
| :simple-snowflake: Role                                                                   | `S_QA_DBT`                               |
| :simple-snowflake: Warehouse                                                              | `TRANSFORMER_QA`                             |

!!! info "What's the reason for this environment?"

    If you want to find out more about why we need a **:simple-snowflake: Quality Assurance** environment and the challenges that come with it, take a look at the [**rationale**](git.md#motivation) behind this decision.

The **:material-magnify-expand: Quality Assurance** (*QA*) environment is designed for integrative testing of multiple features developed by different team members – bridging the gap between individual development efforts and full production deployment. This environment closely mirrors the **:material-star: Production** environment, providing a realistic and comprehensive testing ground.

When a developer merges a **pull request** from their feature branch into the [**`qa`**](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=%2F&version=GBprod&_a=contents) branch, an [**:material-microsoft-azure-devops: Azure Pipeline**](https://learn.microsoft.com/de-de/azure/devops/pipelines/?view=azure-devops) ([:fontawesome-solid-code:](https://dev.azure.com/dglecom/DataHub/_git/Dbt?version=GBprod&path=/.azure-pipelines/cd_qa.yml)) is triggered to compile the project, upload the [:simple-dbt: dbt artifacts](https://docs.getdbt.com/reference/artifacts/dbt-artifacts), run and test new/modified models and deploy the :simple-prefect: Prefect flows.

* **Integrative Testing**: In the QA environment, features from different developers are tested together using real raw data. This allows us to assess how changes interact with each other and ensures that the combined effects of multiple features do not introduce any unintended issues.

    !!! warning "Don't YOLO your features into [**`qa`**](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=%2F&version=GBprod&_a=contents) branch"

        The **:material-magnify-expand: Quality Assurance** environment is strictly for integrative testing, **not** for active development. Developers should only merge features into [**`qa`**](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=%2F&version=GBprod&_a=contents) after they have been thoroughly tested in the **:material-dev-to: Development** environment.

        If an issue arises in QA, it must be addressed through a separate **:simple-jira: Jira** ticket: a new ticket should be created for the bug, and a dedicated bugfix branch should be developed. Once the fix is ready, it should be submitted as a new pull request.

        This approach ensures the QA environment remains stable and issues are properly tracked and resolved.

* **Scheduled Runs with [:simple-prefect: Prefect](../howto/flow.md)**: Data pipelines in the QA environment can be scheduled and executed using Prefect, simulating the timing and sequence of production runs. This enables the team to observe the impact of code changes in a controlled, near-production setting, identifying potential issues before they reach production – see also "[How To Create A New Prefect Flow?](../howto/flow.md)".
* [**:fontawesome-solid-warehouse: Information Architecture Layers**](../modelling/enterprise_data_model.md) (also referred to as "environments"): Like in production, the data models in the QA environment are organized into distinct information architecture layers, each isolated within its own **:simple-snowflake: Snowflake** database. This separation ensures that the data flow and transformations follow the same structure as in production, providing an accurate representation of how the models will behave when deployed.
* **Collaboration with Business Users**: The QA environment is also accessible to business users and spokes, allowing them to investigate the results of changes to the [:simple-dbt: dbt models](https://docs.getdbt.com/docs/build/models). This collaborative approach ensures that the models meet business requirements and function as intended before they are promoted to production.

## :material-star-half: Pre-Production

| :simple-dbt: [`--target`](https://docs.getdbt.com/reference/dbt-jinja-functions/target)   | `preprd`                                     |
| ----------------------------------------------------------------------------------------- | ----------------------------------------- |
| :material-microsoft-azure-devops: Branch                                                  | [`release/[$DATE]`](git.md#start-a-new-feature) |
| :simple-snowflake: Database                                                               | `PRE_PROD`                             |
| :simple-snowflake: Role                                                                   | `S_PREPRD_DBT`                               |
| :simple-snowflake: Warehouse                                                              | `TRANSFORMER_PREPRD`                             |

The :material-star-half: Pre-Production environment serves as the final testing stage before a release is deployed to :material-star: Production. In this environment, a release branch is created from the production branch, and all features that have passed QA are cherry-picked from the [**`qa`**](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=%2F&version=GBprod&_a=contents) branch into the release branch – read more in [**:simple-git: Git** workflow](git.md#prepare-for-production-release).

When a **pull request** from a release branch opens against the [**`prod`**](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=%2F&version=GBprod&_a=contents) branch, an [**:material-microsoft-azure-devops: Azure Pipeline**](https://learn.microsoft.com/de-de/azure/devops/pipelines/?view=azure-devops) ([:fontawesome-solid-code:](https://dev.azure.com/dglecom/DataHub/_git/Dbt?version=GBprod&path=/.azure-pipelines/ci_prod.yml)) is triggered to create a dedicated **:material-star-half: Pre-Production** environment.

Like in [**:material-dev-to: Development**](envs.md#development) and [**:octicons-git-pull-request-16: Pull Request**](envs.md#pull-request), all tables generated during a [`dbt run`](https://docs.getdbt.com/reference/commands/run) operation are placed into the one single schema, regardless of any configurations specified in [`dbt_project.yml`](https://docs.getdbt.com/reference/dbt_project.yml) or [other dbt configuration file](https://docs.getdbt.com/reference/configs-and-properties).

!!! note "Naming convention for :material-star-half: Pre-Production schema "

    The schema will be named `pr_prd_{{ env_var('SYSTEM_PULLREQUEST_PULLREQUESTID') }}` where the environment variable ([`env_var()`](https://docs.getdbt.com/reference/dbt-jinja-functions/env_var)) is and Azure DevOps prefefined system variable [`System.PullRequest.PullRequestNumber`](https://learn.microsoft.com/en-us/azure/devops/pipelines/build/variables?view=azure-devops&tabs=yaml#system-variables-devops-services) meaning the number of the pull request that caused this build.

    This naming convention is configured in [`profiles.yml`](https://dev.azure.com/dglecom/DataHub/_git/Dbt?version=GBprod&path=/.azure-pipelines/config/profiles.yml).

In addition, for cost and speed reasons, only a reduced data set is used here – see also "[_Limiting data processing while developing_](envs.md#limiting-data-processing-while-developing)" for further information.

## :material-star: Production

| :simple-dbt: [`--target`](https://docs.getdbt.com/reference/dbt-jinja-functions/target)   | `prd`                                     |
| ----------------------------------------------------------------------------------------- | ----------------------------------------- |
| :material-microsoft-azure-devops: Branch                                                  | [`prod`](git.md#start-a-new-feature) |
| :simple-snowflake: Database                                                               | `[ENV]_PRD`, e.g. `DL_PRD`                             |
| :simple-snowflake: Role                                                                   | `S_PRD_DBT`                               |
| :simple-snowflake: Warehouse                                                              | `TRANSFORMER_PRD`                             |

The **:material-star: Production** environment (*PROD*) is where our final, validated **:simple-dbt: dbt** models are built and deployed. This environment represents the live, operational state of our data pipelines, where data transformations and processing occur on production data.

Models in production are triggered by **[:simple-prefect: Prefect](../howto/flow.md)** flows, ensuring that data pipelines run according to the scheduled workflows and business requirements. This environment is highly controlled, with all changes passing through rigorous testing in previous environments to ensure stability, reliability, and accuracy.

The production environment is where our data models deliver their value, powering business decisions with accurate and up-to-date data.

When a developer merges a **pull request** from release branch into the [**`prod`**](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=%2F&version=GBprod&_a=contents) branch, an [**:material-microsoft-azure-devops: Azure Pipeline**](https://learn.microsoft.com/de-de/azure/devops/pipelines/?view=azure-devops) ([:fontawesome-solid-code:](https://dev.azure.com/dglecom/DataHub/_git/Dbt?version=GBprod&path=/.azure-pipelines/cd_prod.yml)) is triggered to compile the project, upload the [:simple-dbt: dbt artifacts](https://docs.getdbt.com/reference/artifacts/dbt-artifacts), run and test new/modified models and deploy the :simple-prefect: Prefect flows.

In production, the data models in the PROD environment are organized into distinct [**:fontawesome-solid-warehouse: Information Architecture Layers**](../modelling/enterprise_data_model.md), each isolated within its own **:simple-snowflake: Snowflake** database.