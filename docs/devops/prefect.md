# :simple-prefect: Prefect

## 🧪 Integration Testing

Integration tests for **:simple-prefect: Prefect** flow deployments are executed automatically as part of the CI/CD pipelines using the [Argo Runner Architecture](runner_architecture.md). Each connector must include a `test_*` deployment in its `prefect.yaml` — these are deployed and triggered by the **Test Runner** Kubernetes Jobs.

### How It Works

1. The **Deploy Runner** registers `test_*` deployments in Prefect
2. The **Test Runner** triggers the test flow runs via the Prefect API (`run_deployments.py`)
3. The script polls until the flow run reaches a terminal state
4. A non-zero exit code from the Job causes the ADO pipeline step to fail

Integration tests run at different stages depending on the pipeline:

| Pipeline | Environment | Cluster | When |
|---|---|---|---|
| **PR Checks** | STG (`prefect-stg`) | `dbp07` | On every PR — tests changed connectors only |
| **CI** | STG (`prefect-stg`) | `dbp07` | On merge to `main` — tests changed connectors only |
| **CD** | PRD (`prefect-prd`) | `dbp05` | Before production release — tests all connectors with PRD credentials |

!!! important "Design your test flows to fail on error"
    The test flow must exit with a **Failed** state if anything goes wrong. This ensures the pipeline step detects the failure and blocks the deployment.

### Adding a Test Deployment

Add a `test_` prefixed deployment to your connector's `prefect.yaml`. See the [Orchestration guide](../principles/orchestration.md) and the [Testing guide](../principles/testing.md) for detailed requirements.

### Unit Tests with pytest

In addition to integration tests, each connector can (and should) include unit tests under `prefect/connectors/{connector}/tests/`. These are run by `pytest` in parallel with the ArgoCD-based integration tests during PR checks. See [PR Checks](pr_checks.md#unit-tests-pytest) for details.

## 🤫 Add Credentials/Secrets to Your Prefect Deployments

Prefect [**Blocks**](https://docs.prefect.io/v3/concepts/blocks) manage credentials and connection details required by your flows. There are two levels of blocks:

### Global Blocks (`prefect/blocks.py`)

Infrastructure-wide secrets shared across all connectors (e.g. Docker registry credentials). These are registered by the **Global Blocks Runner** — see [Argo Runner Architecture](runner_architecture.md#global-blocks-runner).

### Connector-Specific Blocks (`prefect/connectors/{connector}/blocks.py`)

Each connector has its own `blocks.py` that registers secrets specific to that connector (e.g. Snowflake credentials, API keys). These are executed by the **Blocks Runner** — see [Argo Runner Architecture](runner_architecture.md#blocks-runner).

### How Secrets Are Managed

Secrets are stored in **GCP Secret Manager** and fetched automatically by the runner at execution time. The `deploy_blocks.py` script:

1. **Parses** your `blocks.py` using AST analysis to detect required environment variables
2. **Fetches** each secret from GCP Secret Manager using a kebab-case naming convention
3. **Loads** the secrets into the environment and executes your `blocks.py`

**Naming convention** — environment variable names are converted to Secret Manager keys:

| Environment variable | GCP Secret Manager key |
|---|---|
| `SNOWFLAKE_PRIVATE_KEY` | `snowflake-private-key` |
| `MY_CONNECTOR_API_TOKEN` | `my-connector-api-token` |

!!! tip "No ADO variable groups needed"
    Unlike the previous mechanism, you no longer need to add secrets to Azure DevOps variable groups or explicitly pass them to pipeline steps. All secrets are stored in **GCP Secret Manager** and fetched automatically by the Argo runner.

!!! warning "New secrets must be added to GCP Secret Manager"
    If your `blocks.py` references a new environment variable, create the corresponding secret in GCP Secret Manager with the kebab-case name. Without it, the blocks runner will fail with a `SecretNotFound` error.

For detailed information on the runner architecture, ConfigMaps, and troubleshooting, see the [Argo Runner Architecture](runner_architecture.md) page.

## 🔔 Add slack user id to your Prefect Deployments

We use **:simple-slack: Slack** notifications to alert users in a Slack channel when a **:simple-prefect: Prefect** flow run fails. These are defined by the **slack_channel** parameter in a `dbt-flow` deployment.

There are currently three supported Slack channels with it's webhooks stored in **:material-microsoft-azure-devops: Azure DevOps** **variable group** `vg-prefect-slack-webhooks`:

| **:simple-slack: Slack** Channel | Value     |
| -------------------------------- | ----------|
| _#prefect-notifications-prd_     | `prod`    |
| _#prefect-notifications-test_    | `test`    |
| _#data-alerts-adtriba_           | `adtriba` |

To tag specific users in these notifications, you can provide one or more **Slack user ID** in the deployment configuration of the flow.

For new deployments, include the `user_ids` in the **parameters** section. For existing deployments, simply add the user ID to the existing parameters.

!!! example "The `user_ids` parameter must be a valid YAML list using dashes for each entry."

    ```yaml
      - name: dbt_build_test
        ...
        parameters:
        ...
        slack_channel: test
        user_ids:
          - U077VPJJK7E
          - U06CLCBJJM9
        ...
    ```

By including the `user_ids`, the specified users will be directly mentioned in the **:simple-slack: Slack** notification when the flow fails.

!!! warning "Make sure you are a member of the relevant Slack channels. If this is not the case, **Florian Pape** is your contact person."

### 🔍 Finding your Slack User ID

To find your Slack User ID within Slack, follow these steps:

1. Open **:simple-slack: Slack**
2. Click on your **profile picture** (left corner) and choose **Profile**
3. Click the **three vertical dots (⋮)** and choose **Copy member ID**

| **:simple-slack: Slack** User        | User ID      |
| ------------------------------------ | -------------|
| Anastasios Melemenis (@a.melemenis)  | `U06CSNLPGDN`  |
| Christina Netzer (@Christina N)      | `U083W4MQ2AU`  |
| Fatma Ezzine (@f.ezzine)             | `U08UKLSKUTH`  |
| Felix Jacubash (@f.jacubasch)        | `U06PSGD4GBC`  |
| Florian Pape (@Florian Pape)         | `U01K0N0TBQF`  |
| Holger Liebig (@h.liebig)            | `U04JMJQ0GQK`  |
| Jan-Niklas Mühlenbrock (@Jan-Niklas) | `U06CLCBJJM9`  |
| Leon Kohorst (@Leon Kohorst)         | `U077VPJJK7E`  |
| Tim Lorsbach (@lorsbach)             | `U1XQEH0J0`    |
| Marius Vollmer (@Marius Vollmer)     | `U02UP4Y72V7`  |
| Marvin Geisler (@Marvin Geisler)     | `U047BP07P55`  |
| Noamane Oudnia (@n.oudnia)           | `U0379MR2J10`  |
| Polina Mamaeva (@Polina Mamaeva)     | `U099582NS7J`  |
| Sebastian Becker (@s.becker)         | `U08HPJLRCF7`  |
| Serkan Cinar (@s.cinar)              | `U06U20ZNCP9`  |
| Selina Hansen (@Selina Hansen)       | `U029FDXHFMZ`  |
| Venelin Petkov (@v.petkov)           | `U04JM2PEHRR`  |
| Valerii Haidar (@Valerii Haidar)     | `U0312Q3JWDR`  |
| Sandy Bekheet (@Sandy Bekheet)       | `U020W1F0VLL`  |