# :material-microsoft-azure-devops: Azure Pipelines CI/CD

## Continous Integration (CI) checks ([`ci_qa.yml`](https://dev.azure.com/dglecom/DataHub/_git/Dbt?version=GBprod&path=/.azure-pipelines/ci_qa.yml))

### 📣 Pull Request Status Check

The CI pipeline includes a [**PR status check**](https://learn.microsoft.com/en-us/azure/devops/repos/git/pull-request-status?view=azure-devops) mechanism that updates the status of [**:octicons-git-pull-request-16: Pull Request**](envs.md#pull-request) based on the latest QA pipeline results. This feature was implemented to prevent users from merging their features into the `qa` branch when the QA pipeline is not in a successful state, which previously resulted in problems like executing `dbt run` with an inconsistent or outdated state (`state:modified`).

The status check works by:

1. Retrieving the latest QA pipeline run status from **:material-microsoft-azure-devops: Azure DevOps**
2. Posting a status update to the [**:octicons-git-pull-request-16: Pull Request**](envs.md#pull-request) with the result (`succeeded`, `failed`, or `error`)
3. Automatically retrying if the QA pipeline is still in progress (3 times, waiting 5 minutes between runs)

This ensures that developers can only merge changes when the QA environment is **stable**, preventing cascading failures and improving overall reliability of the `qa` branch.

<figure markdown>
![QA Status Check](./assets/qa_status_check.png){ width="600px" }
<figcaption></figcaption>
</figure>

When viewing a pull request in Azure DevOps, you'll see the status check in the "*Checks*" section, indicating whether the QA pipeline is successful.

!!! warning "Manual rerun may be needed"

    If the QA pipeline takes longer than the 15 minutes (3 retries × 5 minutes) to complete successfully, the PR status check job may time out.

    In this case, you will need to **manually rerun** the *📣 Update Pull Request Status* pipeline step after the QA pipeline has completed successfully. This can be done by going to the PR's pipeline run, selecting the failed job, and clicking **Rerun failed jobs**.

### 🧐 Evaluate individual CI jobs to run (`job_evaluator`)
The `job_evaluator` job in the :material-microsoft-azure-devops: Azure Pipelines CI/CD workflow is responsible for evaluating which CI jobs should be executed based on the files modified in a [**:octicons-git-pull-request-16: Pull Request**](envs.md#pull-request) (PR). It ensures that only relevant tasks run, optimizing pipeline efficiency and potentially saving **:simple-snowflake: Snowflake** credits.

It identifies changes files between the PR and the [`qa`](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=%2F.azure-pipelines%2Fci_qa.yml&version=GBqa&_a=contents) branch with command

```bash
git diff --name-only origin/qa HEAD | sort -u
```

It the dynamically decides which :material-microsoft-azure-devops: Azure Pipelines jobs to run:

| File(s) Affected | Pipeline Variable Set | Job Triggered |
|-----------------|----------------------|--------------|
| `.azure-pipelines/config/Dockerfile`, `pyproject.toml` | `check_build_runner=True` | Rebuild Docker image for Azure Pipelines runner |
| `models/*`, `macros/*`, `tests/*`, `snapshots/*`, `seeds/*`, `dbt_project.yml`, `packages.yml` | `check_dbt_run=True` | Run `dbt_run`, `dbt_checkpoint` |
| `*.sql` | `check_sqlfluff=True` | Run [SQLFluff](../style_guides/sql.md) linting (`sqlfluff` job) |
| `*.yml`, `*.yaml` | `check_yamllint=True` | Run [YAMLlint](../style_guides/yaml.md) linting (`yamllint` job) |
| `docs/*`, `mkdocs.yml` | `check_mkdocs_validate=True` | Run [MkDocs](mkdocs.md) validation |
| `titan/*` | `check_titan_plan=True` | Run [`titan_plan`](rbac.md#titan-in-cicd) job |
| `prefect/*`, `prefect_*`, `pyproject.toml` | `check_prefect_testing=True` | Run [`check_prefect_testing`](prefect.md#integration-tests-of-flows-in-azure-pipelines) job |

## Create inbound port rule on Prefect NSG for each pull request
The **Network Security Group** (_NSG_) of our Azure Virtual Machine hosting :simple-prefect: **Prefect** server has a set of allowed IPs as a inbound port rule (`AllowPrefectAPI`) consisting of Douglas AG internal **VPN CIDR range** (1).
{ .annotate }

1.  :man_raising_hand: A **CIDR range** (_Classless Inter-Domain Routing_) is a shorthand way to represent a block of IP addresses.

For each [**:octicons-git-pull-request-16: Pull Request**](envs.md#pull-request) the firewall of our Azure Virtual Machine hosting :simple-prefect: **Prefect** server is temporarily opened to allow access from **:material-microsoft-azure-devops: Azure DevOps** [_hosted agents_](https://learn.microsoft.com/en-us/azure/devops/pipelines/agents/hosted?view=azure-devops&tabs=yaml#networking).

Since we cannot predict their IP ranges ahead of time, we have to add the Hosted Agent IP to the NSG to enable communication with the Prefect server using an Azure CLI task (`AzureCLI@2`) issuing a `az network nsg rule create` command and always deleting this rule afterwards.

!!! bug "Ways to identify the possible IP ranges for Microsoft-hosted agents"

    Because Azure DevOps uses the Azure global network, IP ranges vary over time.

    :material-microsoft: **Microsoft** publishes a weekly JSON file listing IP ranges for Azure datacenters, broken out by region. This file is updated weekly with new planned IP ranges. This is a potential improvement to harden the security of our setup even further ([**docs**](https://learn.microsoft.com/en-us/azure/devops/pipelines/agents/hosted?view=azure-devops&tabs=yaml#networking)).

## Alter behavior of CI job

### 🗑️ Delete PR schema before running CI checks

When running multiple CI checks for a [**:octicons-git-pull-request-16: Pull Request**](envs.md#pull-request), it can be helpful to start with a clean slate by **dropping the PR-specific schema** before running the checks. This is especially useful if previous runs have left the schema in an inconsistent state or if you want to ensure that your changes are built from scratch.

By default, the CI pipeline will **automatically** drop the PR-specific schema before running the `dbt clone` and `dbt run` commands. This is controlled by the pipeline parameter `delete_pr_schema` which is set to `true` by default.

If you prefer to **preserve the existing PR schema** (for example, to save time by avoiding rebuilding large models), you can set this parameter to `false` when triggering the pipeline manually.

<figure markdown>
![Delete PR Schema](./assets/delete_pr_schema.png){ width="400px" }
<figcaption></figcaption>
</figure>

The schema deletion is performed using the `drop_target_schema_if_exists` macro which is executed with the PR-specific target:

```bash
dbt run-operation drop_target_schema_if_exists --target pr
```

### Set `--full-refresh` flag for `dbt run`

Before we use the [**Slim CI**](https://docs.getdbt.com/best-practices/best-practice-workflows#run-only-modified-models-to-test-changes-slim-ci) mechanism of **:simple-dbt: dbt** to create the new and modified models within the [**:octicons-git-pull-request-16: Pull Request**](envs.md#pull-request) environment, we first clone ([**:simple-snowflake: Zero Copy Clone**](https://docs.snowflake.com/en/user-guide/object-clone)) any incremental models into the PR-specific schema using [`dbt clone`](https://docs.getdbt.com/reference/commands/clone) â€“ this workflow is thoroughly described [*here*](https://docs.getdbt.com/best-practices/clone-incremental-models).

Since [`is_incremental()`](https://docs.getdbt.com/docs/build/incremental-models#understand-the-is_incremental-macro) flag will most of the be `true`, you might want to set the [`--full-refresh`](https://docs.getdbt.com/reference/commands/run#refresh-incremental-models) flag *explicitly* for the CI execution of your PR-specific `dbt run`. This might be especially relevant if the schema of your incremental model changes.

You can do this by setting the [**label**](https://learn.microsoft.com/en-us/azure/devops/repos/git/pull-requests?view=azure-devops&tabs=browser#add-tags-to-a-pull-request) (also called *tags*) `full-refresh` for your pull request. This ensures that the `dbt run` is executed in full-refresh mode.

<figure markdown>
![Pull Request Label](./assets/full_refresh_label.png){ width="400px" }
<figcaption></figcaption>
</figure>

### Run CI checks on self-hosted runner

Some of our jobs in the CI context, especially the execution of `dbt run`, take longer than the limit allowed by our :material-microsoft-azure-devops: Azure DevOps service tier, so we often experience timeouts and cancel the jobs (> [_one hour runtime_](https://learn.microsoft.com/en-us/azure/devops/pipelines/process/phases?view=azure-devops&tabs=yaml#timeouts)).

If you have long-running CI checks, we offer a [**self-hosted Linux agent**](https://learn.microsoft.com/de-de/azure/devops/pipelines/agents/agents?view=azure-devops&tabs=yaml%2Cbrowser#self-hosted-agents) installed on an Azure VM (`ubuntu20.04`) (see DevOps [**instance**](https://dev.azure.com/dglecom/DataHub/_settings/agentqueues?queueId=1475&view=jobs)). The runtime of the jobs is therefore unlimited, the machine costs approx. 80$/month in this configuration.

!!! question "Why is not every run done on this self-hosted agent?"

    In general, not every CI run runs so long that the runtime timeout of one hour is exceeded. However, since (currently) only one Azure VM is available for executing the Azure pipelines, parallel CI processes potentially block each other, so that a queue is built up, which ultimately negatively affects the feedback cycle for the developer.

You are given the option of using a pull request [**label**](https://learn.microsoft.com/en-us/azure/devops/repos/git/pull-requests?view=azure-devops&tabs=browser#add-tags-to-a-pull-request) (also called *tags*) to control whether the CI checks of the [**:octicons-git-pull-request-16: Pull Request**](envs.md#pull-request) are to be executed via the self-hosted Linux agent - to do this, simply add `self-hosted`:

<figure markdown>
![Pull Request Label](./assets/self_hosted_label.png){ width="400px" }
<figcaption></figcaption>
</figure>

### Optimizing CI Performance in `dbt` with Zero Copy Cloning for Incremental Models

Because our CI job is building modified models into a PR-specific schema ([**:octicons-git-pull-request-16: Pull Request** environment](envs.md#pull-request)), on the first execution of `dbt run --select state:modified+`, the modified incremental model will be built in its entirety because it _does not yet exist in the PR-specific schema_ and [`is_incremental()`](https://docs.getdbt.com/docs/build/incremental-models#understand-the-is_incremental-macro) will be `false`. You’re running in `--full-refresh` mode.

This can be suboptimal because typically incremental models are our largest datasets, so they take a long time to build in their entirety which can slow down development time and incur high warehouse costs.

We try to alleviate these problems by **zero copy cloning** ([**:simple-snowflake: Snowflake** docs](https://docs.snowflake.com/en/user-guide/tables-storage-considerations#label-cloning-tables)) the relevant, pre-existing incremental models from the [**:material-magnify-expand: Quality Assurance**](envs.md#quality-assurance) into the PR-specific schema as the first step of the CI job using the [`dbt clone`](https://docs.getdbt.com/reference/commands/clone) command.

This way, the incremental models already exist in the PR-specific schema when we execute the command `dbt run --select state:modified+` so the [`is_incremental()`](https://docs.getdbt.com/docs/build/incremental-models#understand-the-is_incremental-macro) flag will be `true`.

Because of this **clone step**, the incremental models selected in the `dbt build` on the second step will run in incremental mode – which is **dramatically faster**.

!!! tip "Using PR tag `no-clone` to deactivate cloning from QA environment"

    If you explicitly set `full-refresh` as a pull request tag in **:material-microsoft-azure-devops: Azure DevOps** the `dbt run` in our CI process will be executed in `--full-refresh` mode (see [**docs**](#set---full-refresh-flag-for-dbt-run)).

    If a data *“limiting*" macro (like [`limit_data_by_days_back()`](https://dev.azure.com/dglecom/DataHub/_git/Dbt?version=GBprod&path=/macros/limit_data.sql)) is not implemented in a modified model, a `dbt run --full-refresh` “rebuilds” the modified model from scratch based on the “cloned” upstream model – which is cloned from [**:material-magnify-expand: Quality Assurance**](envs.md#quality-assurance) and thus has basically **ALL** rows like production.

    As a developer you can dynamically decide if you'd like to **opt out** from cloning modified incremental models from [**:material-magnify-expand: Quality Assurance**](envs.md#quality-assurance) environment by adding the pull request tag `no-clone` in **:material-microsoft-azure-devops: Azure DevOps**.


## Supporting Pipelines
### 🚮 Purging old images from an Azure container registry (`acr_purge.yml`)
The pipeline `acr_purge.yml` is responsible for purging old images from an **:material-microsoft-azure: Azure Container Registry** (_ACR_) based on predefined rules ([:material-microsoft: *docs*](https://learn.microsoft.com/en-us/azure/container-registry/container-registry-auto-purge)).

The job uses the `acr purge` command within **Azure CLI** tasks to remove images that meet specific age criteria while ensuring that a minimum number of images are retained where applicable.

| Name | Repository | Tag Pattern | Age Threshold | Minimum Retained |
|-------------|------------|-------------|---------------|------------------|
| 🚮 Purge old `qa` images | `datahub-dbt-prefect` | `^qa.*` | 30 days | 2 |
| 🚮 Purge old `prod` images | `datahub-dbt-prefect` | `^prod.*` | 90 days | 2 |
| 🚮 Purge old `test` images | `datahub-dbt-prefect` | `^test.*` | 14 days | None |
| 🚮 Purge old `dev` images | `datahub-dbt-prefect` | `^dev.*` | 14 days | None |
| 🚮 Purge old `pr` images | `datahub-devops-runner` | `^\d.*` | 45 days | None |

* This pipeline is executed **every Sunday at 9.00 AM** (`cron: 0 9 * * 0`)
* The `--ago` flag determines the **age threshold** for deletion.
* The `--keep` flag ensures that a minimum number of images **remain available**.
* The job ensures optimal storage usage in ACR by automatically removing stale images based on predefined rules.

### 🫳 Drop old/deprecated Snowflake pull requests schemas (`drop_pr_schemas.yml`)
The pipeline `drop_pr_schemas.yml` is designed to automatically clean up outdated **:simple-snowflake: Snowflake** schemas associated with
[**:octicons-git-pull-request-16: Pull Request**](envs.md#pull-request) in database `PULL_REQUEST`. It runs every _Sunday_ at _9:00 AM UTC_ and
removes schemas linked to **completed** or **abandoned** PRs.

This pipeline helps maintain a clean database environment by removing unused PR-related schemas, ensuring efficient resource utilization.

The pipelines fetches lists of completed and abandoned PRs using Azure CLI (`az repos pr list`) and puts them as an argument to
**:simple-dbt: data build tool** macro [`drop_pr_schemas()`](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=/macros/drop_pr_schemas.sql&version=GBprod&_a=contents) (see [_docs_](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=%2Fmacros%2Fmacros.yml&version=GBprod&_a=contents)).

!!! question "Why is this necessary?"

    * **Abandoned** PR schemas are not automatically deleted because the continuous deployment (CD) pipeline (`cd_qa.yml`) for the [**:material-magnify-expand: QA environment**](../devops/envs.md#quality-assurance) does not run when PRs are closed without merging to `qa`.
    * **Completed** PR schemas should be deleted automatically by **:material-microsoft-azure-devops: Azure Pipelines** job `delete_pr_schema` in `cd_qa.yml`.

### 🧯 Delete stale branches from Azure Repos (`delete_stale_branches.yml`)
Managing remote branches is crucial in keeping a **:simple-git: Git** repository clean and efficient – see our [**:simple-git: Git** workflow](git.md).

Over time, stale branches of [**:octicons-git-pull-request-16: Pull Request**](envs.md#pull-request) accumulate, making navigation harder and slowing down repository operations. In **:material-source-repository: Azure Repos**, branches that haven't been used in months clutter the repository, potentially causing confusion and unnecessary storage costs.

The pipeline `delete_stale_branches.yml` is designed to automatically clean up outdated/stale branches associated. It runs every _Sunday_ at _10:00 AM UTC_.

The pipeline…

  1. Fetches all remote branches from repository `Dbt` in **:material-microsoft-azure-devops: Azure DevOps** project `DataHub`.
  2. Check the **last commit date** for each branch.
  3. Deletes branches that haven't been modified in **6+ months**.
  4. The scripts skips our [**'_long living_' branches**](git.md#long-living-branches) `prod` and `qa` (see environment variable `EXCLUDED_BRANCHES`)

### ♻️ Prune Docker images from Azure VMs (`prune_docker_images.yml`)

The pipeline `prune_docker_images.yml` is designed to automatically prune unused **:simple-docker: Docker** images from two specific **:material-microsoft-azure: Azure** VMs every **Sunday** at **11:00 AM** on the `prod` branch. This cleanup is essential to prevent the hard drives of the virtual machines from running out of space due to accumulated Docker artifacts.

It temporarily modifies the **Network Security Group** (*NSG*) rules to allow inbound SSH access from the Azure DevOps hosted agent's IP address so that cleanup operations can be securely performed. The pipeline runs two jobs: one targeting a Prefect server VM and the other a self-hosted Linux agent VM.

Each job creates an inbound NSG rule using the Azure CLI, connects to the VM via SSH, and runs [`docker system prune -af`](https://docs.docker.com/reference/cli/docker/system/prune/) to remove unused Docker resources. After pruning, the pipeline ensures security by deleting the NSG rule that was added.