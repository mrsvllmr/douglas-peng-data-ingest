# :simple-prefect: Prefect

## 🧪 Integration tests of flows in Azure Pipelines

For testing the integrity of a **:simple-prefect: Prefect** flow/deployment before sending it to the server you can add an test deployment to `prefect_test.yaml`, which contains our integration tests – for example, the execution of `dbt deps` and `dbt debug` to ensure the functionality of `dbt_flow.py`.

!!! warning "Transition to :simple-pytest: `pytest` testing framework in Azure Pipelines"

    The current setup will be transitioned to a regular `pytest` framework as soon as the implementation in Azure Pipelines is complete. Stay tuned for updates!

Within the CI pipeline (`qa`), each deployment is deployed to the **:simple-prefect: Prefect** server instance starting with the pattern `test_*` in `prefect_test.yaml`.

!!! example "Add you integration tests to `ci_qa.yml`"

    Since it's not possible to use a **pattern syntax** for the flow name in the `prefect deployment run` command, you need to add the flows one by one like:

    ```bash title=".azure-pipelines/ci_qa.yml"
      - script: |
          declare -A commands
          commands["test_dbt_flow"]="prefect deployment run 'dbt-flow/test_dbt_flow' --tag 'PR$(System.PullRequest.PullRequestId)' --watch --watch-interval 15 --watch-timeout 300"
          commands["test_copy_adobe_analytics_datafeeds"]="prefect deployment run 'copy-adobe-analytics-datafeeds/test_copy_adobe_analytics_datafeeds' --tag 'PR$(System.PullRequest.PullRequestId)' --watch --watch-interval 15 --watch-timeout 600"
          commands["{YOUR_DEPLOYMENT_NAME}"]="prefect deployment run '{YOUR-FLOW-NAME}/{YOUR_DEPLOYMENT_NAME}' --tag 'PR$(System.PullRequest.PullRequestId)' --watch --watch-interval 15 --watch-timeout 600"
        displayName: 🧪 Run integration test flows in Prefect test environment
    ```
    <br>
    It is important that you design you test/flow run **to fail** (exit code `1`) so that the **:material-microsoft-azure-devops: Azure Pipelines** jobs fails as well.

    Because we run the deployment in `--watch` mode the **:material-microsoft-azure-devops: Azure Pipelines** job polls the result of the flow run until a terminal state is reached.

    ℹ️ Notes
    - `--watch-interval` (INTEGER) – How often to poll the flow run for state changes (in seconds). [default: None]
    - `--watch-timeout` (INTEGER) – Timeout for `--watch`. [default: None]

    ```bash title="Azure Pipelines example  for a failed integration test."
    Creating flow run for deployment 'dbt-flow/test_dbt_flow'...
    Created flow run 'burgundy-locust'.
    └── UUID: e18b62ab-0e2a-4e58-b9a0-ca4e2428ef26
    └── Parameters: {'dbt_cmd': ['dbt deps', 'dbt debugt'], 'dbt_target': 'qa', 'job_artifact_dirs': ['target', 'logs'], 'slack_channel': None}
    └── Job Variables: {}
    └── Scheduled start time: 2025-03-26 09:38:01 CET (now)
    └── URL: http://127.0.0.1:4200/runs/flow-run/e18b62ab-0e2a-4e58-b9a0-ca4e2428ef26
    Watching flow run 'burgundy-locust'...
    09:38:03.755 | INFO    | prefect - Flow run is in state 'Scheduled'
    09:38:08.767 | INFO    | prefect - Flow run is in state 'Pending'
    09:38:13.776 | INFO    | prefect - Flow run is in state 'Pending'
    09:38:20.830 | INFO    | prefect - Flow run is in state 'Running'
    09:38:25.842 | INFO    | prefect - Flow run is in state 'Running'
    09:38:30.852 | INFO    | prefect - Flow run is in state 'Failed'
    Flow run finished in state 'Failed'.
    ##[error]❌ Integration test for Prefect deployment 'test_dbt_flow' failed.
    ```

## 🤫 Add credentials/secrets to your Prefect deployments

Prefect [**Blocks**](https://docs.prefect.io/v3/develop/blocks) are defined and managed in the [`prefect/blocks.py`](https://dev.azure.com/dglecom/DataHub/_git/Dbt?version=GBprod&path=/prefect/blocks.py) file. This script is automatically executed as part of the **:simple-python: Python** environment setup prior to each **:simple-prefect: Prefect** deployment within the **:material-microsoft-azure-devops: Azure DevOps** pipelines.

The execution of `blocks.py` relies on a set of **environment variables**(1) containing the required (often secret) values. These variables must be present in the pipeline context for the block creation to succeed.
{ .annotate }

1. **ℹ️ Environment variables** are *key-value pairs* used to configure applications without hardcoding values into the codebase.

    They are typically used to store settings like API keys, database credentials, or environment-specific values (e.g., development vs. production).

    In CI/CD pipelines, environment variables help pass configuration and secrets securely to different steps during execution.


Environment variables are injected into the pipeline context through [**variable groups**](https://learn.microsoft.com/en-us/azure/devops/pipelines/library/variable-groups?view=azure-devops&tabs=azure-pipelines-ui%2Cyaml#create-a-variable-group) defined in the [**asset libraries**](https://learn.microsoft.com/en-us/azure/devops/pipelines/library/?view=azure-devops). To introduce new secrets or variables required by `blocks.py`, simply create and add a new variable group to the pipeline configuration like

```
variables:
  - group: YOUR_VARIABLE_GROUP_NAME
```

!!! tip "🔐 Secret Variables Must Be Explicitly Passed to Execution Step"

    If a variable in a variable group is marked as a **secret**, it must be **explicitly** added as an environment variable to the specific `step` that executes the Prefect `blocks.py`. Secret variables are not automatically passed into the environment context of pipeline steps for security reasons.

    See example for `YOUR_VARIABLE_GROUP_VARIABLE_NAME`:

    ```
      - script: |
          python prefect/blocks.py
        env:
          PREFECT_ACR_REPO_URL: $(prefectacrrepourl)
          PREFECT_ACR_USER: $(prefectacruser)
          ...
          ADJUST_API_TOKEN: $(ADJUST_API_TOKEN)
          YOUR_SECRET_ENV_VAR_NAME: $(YOUR_VARIABLE_GROUP_VARIABLE_NAME)
        timeoutInMinutes: 10
        retryCountOnTaskFailure: 2
        displayName: 🔑 Set credentials for Prefect Blocks
    ```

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