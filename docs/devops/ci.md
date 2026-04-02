# :material-sync: Continuous Integration

The **Continuous Integration** pipeline automatically deploys approved **:simple-prefect: Prefect** deployments to the **QA environment** when pull requests are merged into the `main` branch.

This pipeline ensures that all connector changes are validated through integration testing before being deployed to the QA Prefect environment, providing a safe testing ground before production releases.

## Pipeline Overview

**Pipeline Name**: `Continuous Integration`

**Trigger**: Commits to the `main` branch (after PR merge)

**Batch Mode**: Disabled (`batch: false`) - each commit triggers a separate run

**Lock Behavior**: Sequential (`lockBehavior: sequential`) - prevents concurrent runs

**Agent Pool**: `kube-base-agent`

**Repository**: Data Ingest Framework Repository

The pipeline executes in two stages: preparation/testing and deployment to QA.

!!! info "Why Sequential Lock Behavior?"
    The sequential lock ensures that only one deployment runs at a time, preventing race conditions when multiple PRs are merged in quick succession. This guarantees consistent Prefect state in the QA environment.

## Stage 1: Prepare Deployment

### 🛠️ Build Docker Runner Image

**Job Name**: `build_runner`

**Purpose**: Maintains the Docker image used by CI/CD pipelines with all necessary tools.

**Conditional Build Logic**:
```bash
# Image is rebuilt only if these files changed in the latest commit:
git diff --name-only HEAD HEAD~1 -- '.azure-pipelines/config/Dockerfile' 'pyproject.toml'
```

**Execution**:
- Builds and pushes image to GCP Artifact Registry
- Always tagged as `main`
- Only builds if dependencies changed

**Why Conditional**: Building Docker images is resource-intensive. Conditional execution saves time and registry storage costs.

### 🏷️ Tag and Push Beta Release

**Job Name**: `tag_release`

**Dependencies**: `build_runner`

**Container**: Custom DevOps runner image

**Purpose**: Uses **Commitizen** to automatically bump the version as a **beta pre-release** and push the tag to `main`, giving every STG deployment a traceable version.

**Execution Steps**:

1. Configure Git identity for Commitizen
2. Run `cz bump --prerelease beta` — increments the version with a `b` suffix (e.g. `1.4.0b1`)
3. Push the commit and tag to `origin/main`
4. Update the Azure Pipelines build number and add a build tag

**Output variable**: `set_version.czVersion` — passed to `build_argo_runner` and `connector_changes`

### 🛠️ Build Docker Image for Argo Runner

**Job Name**: `build_argo_runner`

**Dependencies**: `tag_release`

**Purpose**: Builds and pushes the `prefect-connector-runner` Docker image at the beta-tagged revision. This image is used by the Kubernetes Jobs created by ArgoCD to run `prefect deploy` inside the cluster.

**Execution Steps**:

1. Check out the repository at the beta tag (`git checkout tags/{czVersion}`)
2. Set the image tag to `stg-{commit_id}`
3. Log in to GCP Artifact Registry
4. Build and push:
   ```bash
   docker-buildx \
     --file prefect/runner/Dockerfile \
     --tag "${ARGO_RUNNER_IMAGE}:stg-{commit_id}" \
     --build-arg GIT_COMMIT="{commit_id}" \
     --push .
   ```

**Image**: `{gcp-docker-container-repository}/prefect-connector-runner:stg-{commit_id}`

**Output variable**: `set_argo_tag.runnerTag` — the image tag used by ArgoCD app Helm values

### 🔍 Detect Connector Changes

**Job Name**: `connector_changes`

**Dependencies**: `tag_release`

**Container**: Custom DevOps runner image

**Purpose**: Identifies which connectors have changed to deploy only affected deployments.

**Detection Logic**:

1. Determine the second most recent stable Git tag (the previous release baseline)
2. Run the detection script against that baseline:
   ```bash
   python .azure-pipelines/scripts/detect_connector_changes.py --base-branch {secondMostRecentTag}
   ```

**Output**: JSON matrix of changed connectors:
```json
{
  "bigquery_emarsys": {
    "connector_name": "bigquery_emarsys",
    "prefect_file": "prefect.yaml"
  }
}
```

**Why This Matters**: Selective deployment reduces QA deployment time and minimizes unnecessary Prefect state changes.

### 🥁 Prepare Prefect Testing

**Job Name**: `prepare_prefect_testing`

**Dependencies**: `tag_release`, `build_argo_runner`, `connector_changes`

**Container**: Custom DevOps runner image

**Condition**: Only runs if connectors have changed

**Purpose**: Deploys shared Prefect credential blocks (global `blocks.py`) via ArgoCD before connector deployments begin.

**Execution Steps**:

1. **Fetch ArgoCD token**: Retrieves `argo-api-token` from GCP Secret Manager using `.azure-pipelines/templates/steps/fetch-gcp-secret.yml`
2. **Sync global blocks app**: Triggers ArgoCD to sync `prefect-blocks-stg`, which runs a Kubernetes Job executing `prefect/blocks.py` inside the cluster

**ArgoCD app**: `prefect-blocks-stg`

!!! info "Why ArgoCD instead of direct Prefect CLI?"
    ADO pipeline agents are not permitted to communicate directly with Prefect server or production cluster applications. All deployment work is delegated to ArgoCD, which creates Kubernetes Jobs inside the cluster — avoiding cross-cluster network access.

## Stage 2: Deploy Connectors

### 🚀 Deploy to STG Environment

**Job Name**: `prefect_deploy`

**Strategy**: Matrix execution (one job per changed connector)

**Timeout**: 60 minutes

**Condition**: Only runs if connector matrix is not empty

**Purpose**: Deploys connector-specific Prefect Blocks and `*_qa` deployments for each changed connector via ArgoCD.

**Execution Steps Per Connector**:

1. **Check for `kustomization.yaml` and `blocks.py`**: Connectors missing either file are skipped for the blocks step
2. **Fetch ArgoCD token**: Retrieves `argo-api-token` from GCP Secret Manager
3. **Sync connector blocks app**: Triggers `prefect-blocks-{connector}-stg` to register connector-specific credential blocks
4. **Check for `kustomization.yaml`**: Connectors without it are skipped for the deploy step
5. **Sync connector deploy app**: Triggers `prefect-deploy-{connector}-stg` to run `prefect deploy -n "*_qa"` inside the cluster

**ArgoCD apps**:

| App | Purpose |
|---|---|
| `prefect-blocks-{connector}-stg` | Runs connector `blocks.py` |
| `prefect-deploy-{connector}-stg` | Deploys `*_qa` deployments |

**Deployment Environment**:
- `EXECUTION_ENV`: `stg`
- Prefect work pool: Connector-specific STG work queues

**What Gets Deployed**:
- All deployments ending with `_qa` from the connector's `prefect.yaml`
- Docker images built and pushed during deployment
- Schedules configured as per `prefect.yaml`

**Example Deployments**:
```yaml
# From prefect/connectors/bigquery_emarsys/prefect.yaml
- copy_bigquery_de_emarsys_qa
- copy_bigquery_at_emarsys_qa
- copy_bigquery_fr_emarsys_qa
```

### 📖 Publish MkDocs to GCS (STG)

**Job Name**: `publish_mkdocs`

**Dependencies**: None within the stage (runs in parallel with `prefect_deploy`)

**Container**: Custom DevOps runner image

**Purpose**: Builds the MkDocs documentation site and uploads it to the STG GCS bucket on every merge to `main`.

**Execution Steps**:

1. Check out `main`
2. Build in strict mode: `mkdocs build --strict`
3. Upload via `gcs_sync.py`:
   - **Bucket**: `bkt-dgl-n-assets-datahub-artifacts-stg`
   - **Path**: `peng/data-ingest-framework`
   - **SA key**: fetched from GCP Secret Manager (`gcp-bkt-dgl-n-assets-datahub-artifacts-stg-sa-key`) via the `prj-dgl-n-assets-secret-reader-sa-key` service account

## Pipeline Execution Flow

```mermaid
graph LR
    A[PR Merged to main] --> B[build_runner]
    B --> C{Image Changed?}
    C -->|Yes| D[Build and Push runner image]
    C -->|No| E[Skip Build]
    D --> TR[tag_release]
    E --> TR
    TR --> BA[build_argo_runner]
    TR --> F[connector_changes]
    BA --> H[prepare_prefect_testing]
    F --> G{Connectors Changed?}
    G -->|Yes| H
    G -->|No| I[Pipeline Complete - No Changes]
    H --> HA[ArgoCD: prefect-blocks-stg]
    HA --> K[prefect_deploy Matrix]
    K --> KA[ArgoCD: prefect-blocks-connector-stg]
    KA --> KB[ArgoCD: prefect-deploy-connector-stg]
    K --> MK[publish_mkdocs]
    MK --> MKA[Upload docs to GCS STG]
    KB --> O[Pipeline Complete]
    MKA --> O
```

## Monitoring and Verification

### Successful Execution

When the pipeline completes successfully:
- All changed connectors have their QA deployments updated in Prefect
- Docker images are available in GCP Artifact Registry
- Prefect schedules are active (if configured)

**Verification Steps**:

1. **Check Prefect UI** (QA environment):
   ```
   http://<prefect_vm_ip>:4200
   ```
   - Navigate to Deployments
   - Verify deployment versions updated
   - Check schedules are correct

2. **Verify Docker Images**:
   - Check GCP Artifact Registry for new image tags
   - Tag format: `stg-{commit_id}`

3. **Test Deployment Runs**:
   - Manually trigger a QA deployment
   - Monitor execution in Prefect UI
   - Verify data lands in Snowflake QA schemas

### Failed Execution

If the pipeline fails, common causes and resolutions:

**Build Runner Failed**:
- Docker build errors: Check Dockerfile syntax
- Missing dependencies: Verify `pyproject.toml`

**Tag Release Failed**:
- Commitizen error: Verify conventional commit messages since last tag
- Git push error: Check pipeline service account permissions

**Connector Changes Failed**:
- Script error: Check Python script logic
- Git diff issues: Verify repository state

**Prepare Prefect Testing Failed**:
- ArgoCD token: Check GCP Secret Manager access
- Blocks deployment: Check credential validity in `prefect/blocks.py`
- Missing secrets: Verify `gcp-secret-retrievers` variable group

**Prefect Deploy Failed**:
- Deployment syntax errors: Validate `prefect.yaml`
- ArgoCD sync error: Check ArgoCD app state and connector `kustomization.yaml`
- Docker push failed: Check GCP Artifact Registry permissions

**Recovery Steps**:
1. Review pipeline logs for specific error messages
2. Check Prefect UI for deployment state
3. Verify ArgoCD app status for failing connector
4. Re-run failed jobs if transient error
5. Create new PR with fixes if configuration error

## Integration Testing in QA

After successful CI deployment, **manually test** in the QA environment:

1. **Trigger QA Deployment**:
   - Use Prefect UI or CLI
   - Run with typical production parameters
   - Monitor execution logs

2. **Validate Data Quality**:
   - Check Snowflake QA schemas for new data
   - Verify row counts and data freshness
   - Compare with source system

3. **Test Error Scenarios**:
   - Simulate source system failures
   - Verify retry logic
   - Check error notifications

4. **Performance Testing**:
   - Monitor execution duration
   - Check Snowflake warehouse usage
   - Validate incremental loading

!!! success "QA Approval Gate"
    Only after successful QA testing should the code be promoted to production via the [Continuous Delivery](cd.md) pipeline.

## Environment Variables and Secrets

### Variable Groups

The CI pipeline loads the following Azure DevOps variable groups at the pipeline level:

**lock-ci-peng-data-ingest-framework**:
- Ensures only one CI run executes at a time (sequential lock behavior)

**gcp-secret-retrievers**:
- `prj-dgl-n-assets-secret-reader-sa-key`: Base64-encoded GCP service account key used to fetch secrets from GCP Secret Manager

**gcp-containers**:
- `gcp-docker-container-repository`: GCP Artifact Registry base URL
- `gcp-docker-sa-key`: Service account key for Docker login

### ArgoCD API Token

The ArgoCD API token (`argo-api-token`) is **not** stored in an Azure DevOps variable group. It is fetched at runtime from **GCP Secret Manager** at the start of each job that needs it:

```yaml
- template: templates/steps/fetch-gcp-secret.yml
  parameters:
    secretName: argo-api-token
    saKeyVariable: prj-dgl-n-assets-secret-reader-sa-key
    outputVariableName: ARGO_API_TOKEN
```

The token is marked `issecret=true` and is always masked in pipeline logs.

### Security Best Practices

- **ArgoCD token from GCP Secret Manager**: Not stored in ADO variable groups; fetched per-job at runtime
- **Never log secrets**: All secret variables are masked in logs
- **Minimal permissions**: Service accounts have least privilege access
- **Separate environments**: STG and PRD use different GCP service accounts and secrets

## Performance Optimization

### Selective Deployment

Only changed connectors are deployed, reducing average pipeline time from ~45 minutes (all connectors) to ~10 minutes (typical single connector).

### Conditional Image Build

Docker image builds only when dependencies change, saving 5-8 minutes on most runs.

### Parallel Matrix Execution

Multiple connectors deploy in parallel when changed together, maximizing throughput.

## Related Documentation

- [Pull Request Checks](pr_checks.md) - Pre-merge validation pipeline
- [Continuous Delivery](cd.md) - Production release pipeline
- [YAML Style Guide](../style_guides/yaml.md) - Prefect deployment configuration standards
- [Prefect Documentation](https://docs.prefect.io/) - Prefect workflow orchestration
- [dlt Documentation](https://dlthub.com/docs/intro) - Data load tool framework

## Best Practices

### Before Merging to Main

- Ensure all PR checks passed
- Review integration test results
- Verify connector configuration changes
- Update documentation if needed

### After Pipeline Runs

- Check Prefect UI for successful deployment
- Verify schedules are correct
- Test QA deployments manually
- Monitor first scheduled run
- Notify relevant stakeholders

### When Issues Occur

- Don't panic - QA environment is safe for testing
- Review logs in Azure Pipelines and Prefect UI
- Check Snowflake for data quality issues
- Roll back by creating a revert PR if needed
- Document issues in JIRA for tracking
