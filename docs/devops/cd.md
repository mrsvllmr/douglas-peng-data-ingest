# :material-rocket-launch: Continuous Delivery

The **Continuous Delivery** pipeline orchestrates production releases of **:simple-prefect: Prefect** deployments with comprehensive testing, approval gates, and version tagging.

This pipeline ensures that only thoroughly tested and approved changes reach the production Prefect environment, maintaining the highest standards for data pipeline reliability.

## Pipeline Overview

**Pipeline Name**: `Continuous Delivery – Release to PROD environment`

**Trigger**: Manual execution only (`trigger: none`)

**Agent Pool**: `kube-base-agent`

**Repository**: Data Ingest Framework Repository

The pipeline executes in three stages: pre-deployment tasks (tagging), integration testing, and production deployment with approval gates.

!!! danger "Production Impact"
    This pipeline deploys to the **PRODUCTION** Prefect environment. All changes directly affect live data pipelines. Never bypass testing or approval steps.

## Pipeline Parameters

### Required Inputs

**annotatedTagMessage**:
- Human-readable release description used as the Git annotated tag message
- Passed to `cz bump --annotated-tag-message` to describe the release
- Also used to generate the changelog entry

**Example**:
```yaml
annotatedTagMessage: "Add BigQuery Emarsys connector for Poland and Czech Republic"
```

The version number itself is determined automatically by **Commitizen** (`cz bump`) based on conventional commit messages since the last tag — you do not specify it manually.

## Stage 1: Pre-Deployment Tasks

### 🏷️ Tag and Push Release

**Job Name**: `tag_release`

**Container**: Custom DevOps runner image

**Purpose**: Uses **Commitizen** to automatically determine the next semantic version, create an annotated Git tag, generate a changelog, and push everything to `main`.

**Execution Steps**:

1. Configure Git identity for Commitizen
2. Get the latest stable tag (for changelog baseline)
3. Run `cz bump` — determines the version increment from conventional commits and creates the annotated tag
4. Generate a release changelog entry under `docs/releases/` and commit it with `[skip ci]`
5. Push the commit and tag to `origin/main`
6. Update the Azure Pipelines build number and add a build tag

**Output variable**: `set_version.czVersion` — the bumped version string, passed to downstream jobs

### 🛠️ Build Docker Image for Argo Runner

**Job Name**: `build_argo_runner`

**Dependencies**: `tag_release`

**Purpose**: Builds and pushes the `prefect-connector-runner` Docker image that is used by the Kubernetes Jobs created by ArgoCD to run `prefect deploy` inside the cluster.

**Execution Steps**:

1. Check out the repository at the tagged release (`git checkout tags/{czVersion}`)
2. Set the image tag to `prd-{commit_id}`
3. Log in to GCP Artifact Registry
4. Build and push the image:
   ```bash
   docker-buildx \
     --file prefect/runner/Dockerfile \
     --tag "${ARGO_RUNNER_IMAGE}:prd-{commit_id}" \
     --build-arg GIT_COMMIT="{commit_id}" \
     --push .
   ```

**Image**: `{gcp-docker-container-repository}/prefect-connector-runner:prd-{commit_id}`

**Output variable**: `set_argo_tag.runnerTag` — the image tag used by ArgoCD app Helm values

### 📋 List All Connectors

**Job Name**: `list_connectors`

**Dependencies**: `tag_release`

**Container**: Custom DevOps runner image

**Purpose**: Generates a matrix of all connectors with `prefect.yaml` files for parallel deployment.

**Execution Steps**:

1. **Checkout Tagged Release**:
   ```bash
   git checkout tags/v1.5.0
   ```
2. **Generate Matrix**:
   ```bash
   python .azure-pipelines/scripts/list_connector_prefect_files.py
   ```
3. **Output Matrix**:
   ```json
   {
     "bigquery_emarsys": {
       "connector_name": "bigquery_emarsys",
       "prefect_file": "prefect.yaml"
     },
     "salesforce": {
       "connector_name": "salesforce",
       "prefect_file": "prefect.yaml"
     }
   }
   ```

**Why List All Connectors**: Unlike CI (which deploys only changed connectors), CD deploys **all** connectors to ensure production environment is fully synchronized with the tagged release.

### 🔑 Set Credentials for Prefect Blocks

**Job Name**: `prefect_blocks`

**Dependencies**: `tag_release`

**Container**: Custom DevOps runner image

**Purpose**: Deploys shared Prefect credential blocks (global `prefect/blocks.py`) for the PRD environment via ArgoCD.

**Execution Steps**:

1. **Fetch ArgoCD token**: Retrieves `argo-api-token` from GCP Secret Manager using the PRD service account key (`prj-dgl-p-assets-secret-reader-sa-key`)
2. **Sync global blocks app**: Triggers ArgoCD to sync `prefect-blocks-prd`, which creates a Kubernetes Job that executes `prefect/blocks.py` inside the cluster

**ArgoCD app**: `prefect-blocks-prd`

!!! info "Why ArgoCD instead of direct Prefect CLI?"
    ADO pipeline agents are not permitted to communicate directly with Prefect server or the production Kubernetes cluster. All deployment work is delegated to ArgoCD, which creates Kubernetes Jobs inside the cluster — avoiding cross-cluster network access entirely.

!!! warning "Credential Separation"
    PRD uses a separate GCP service account (`prj-dgl-p-assets-secret-reader-sa-key`) from STG (`prj-dgl-n-assets-secret-reader-sa-key`) to prevent accidental cross-environment secret access.

## Stage 2: Testing Connectors

### 🚀 Deploy Test Deployments to Pre-Prod

**Job Name**: `prefect_deploy_preprod`

**Strategy**: Matrix execution (one job per connector)

**Condition**: Only runs if connector matrix is not empty

**Purpose**: Deploys `test_*` Prefect deployments for all connectors via ArgoCD using PRD infrastructure.

**Execution Steps Per Connector**:

1. **Check for `kustomization.yaml`**: Connectors without it are skipped
2. **Fetch ArgoCD token**: Retrieves `argo-api-token` from GCP Secret Manager (PRD SA key)
3. **Sync test deploy app**: Triggers `prefect-test-deploy-{connector}-prd` to run `prefect deploy -n "test_*"` inside the cluster

**ArgoCD app**: `prefect-test-deploy-{connector-name}-prd`

### 🧪 Integration Testing

**Job Name**: `prefect_testing`

**Dependencies**: `prefect_deploy_preprod`

**Strategy**: Matrix execution (one job per connector)

**Timeout**: 720 minutes (12 hours)

**Condition**: Only runs if connector matrix is not empty

**Purpose**: Deploys connector-specific blocks and runs `test_*` flow runs for each connector, validating production credentials before actual deployment.

**Execution Steps Per Connector**:

1. **Check for `kustomization.yaml` and `blocks.py`**: Connectors missing either are skipped
2. **Fetch ArgoCD token**: Retrieves `argo-api-token` from GCP Secret Manager (PRD SA key)
3. **Sync connector blocks app**: Triggers `prefect-blocks-{connector}-prd` to register connector-specific credential blocks
4. **Sync test run app**: Triggers `prefect-test-{connector}-prd` to execute `test_*` flow runs and wait for completion

**ArgoCD apps**:

| App | Purpose |
|---|---|
| `prefect-blocks-{connector}-prd` | Runs connector `blocks.py` |
| `prefect-test-{connector}-prd` | Runs `test_*` flow runs |

**Test Environment**:
- Uses PRD credentials
- `EXECUTION_ENV` is set to `test` by the Helm chart (overrides `prd` when deployment pattern is `test_*`)
- Prefect work queue: `fastlane`

**What Tests Verify**:
- PRD credentials are valid and accessible
- Source system connectivity works
- Data extraction succeeds
- Snowflake loading completes
- Error handling functions correctly

!!! danger "Integration Test Failures"
    If any integration test fails, the pipeline **stops** before production deployment. This prevents broken connectors from reaching production. Investigate and fix issues before re-running.

## Stage 3: Production Deployment

### 🚀 Deploy to Production

**Job Name**: `prefect_deploy_prod`

**Dependencies**: Stage `pre_deployment_tasks` and `testing_connectors`

**Environment**: `production` — triggers an Azure DevOps environment approval gate before execution

**Container**: Custom DevOps runner image

**Strategy**: Matrix execution (one job per connector)

**Condition**: Only runs after approval and if connector matrix is not empty

!!! info "Approval Gate"
    The `environment: production` declaration in Azure Pipelines enforces an explicit human approval before this job runs. Approvers should verify all integration tests passed, deployment timing is appropriate, and a rollback plan is in place.

**Purpose**: Deploys `*_prod` Prefect deployments for all connectors via ArgoCD.

**Execution Steps Per Connector**:

1. **Check for `kustomization.yaml`**: Connectors without it are skipped
2. **Fetch ArgoCD token**: Retrieves `argo-api-token` from GCP Secret Manager (PRD SA key)
3. **Sync production deploy app**: Triggers `prefect-deploy-{connector}-prd` to run `prefect deploy -n "*_prod"` inside the cluster

**ArgoCD app**: `prefect-deploy-{connector-name}-prd`

**Deployment Environment**:
- `EXECUTION_ENV`: `prd`
- Prefect work pools: Production work queues per connector

**What Gets Deployed**:
- All deployments ending with `_prod` from the connector's `prefect.yaml`
- Docker images built and pushed during deployment
- Production schedules activated

**Example Production Deployments**:
```yaml
# From prefect/connectors/bigquery_emarsys/prefect.yaml
- copy_bigquery_de_emarsys_prod
- copy_bigquery_at_emarsys_prod
- copy_bigquery_fr_emarsys_prod
- copy_bigquery_pl_emarsys_prod
- copy_bigquery_cz_emarsys_prod
```

### 📖 Publish MkDocs to GCS (PROD)

**Job Name**: `publish_mkdocs`

**Dependencies**: None within the stage (runs in parallel with `prefect_deploy_prod`)

**Container**: Custom DevOps runner image

**Purpose**: Builds the MkDocs documentation site and uploads it to the production GCS bucket, so the latest docs are always published alongside each release.

**Execution Steps**:

1. Check out `main` (not the release tag — docs always reflect the latest state of main)
2. Build the docs in strict mode: `mkdocs build --strict`
3. Upload to GCS via `gcs_sync.py`:
   - **Bucket**: `bkt-dgl-p-assets-datahub-artifacts-prd`
   - **Path**: `peng/data-ingest-framework`
   - **SA key**: fetched from GCP Secret Manager (`gcp-bkt-dgl-p-assets-datahub-artifacts-prd-sa-key`) via the `prj-dgl-p-assets-secret-reader-sa-key` service account

## Pipeline Execution Flow

```mermaid
graph TD
    A[Manual Trigger] --> B[tag_release]
    B --> C[list_connectors]
    B --> D[prefect_blocks]
    B --> BA[build_argo_runner]
    C --> G[prefect_deploy_preprod Matrix]
    D --> DA[ArgoCD: prefect-blocks-prd]
    DA --> G
    BA --> G
    G --> GA[ArgoCD: prefect-test-deploy-connector-prd]
    GA --> H[prefect_testing Matrix]
    H --> HA[ArgoCD: prefect-blocks-connector-prd]
    HA --> HB[ArgoCD: prefect-test-connector-prd]
    HB --> K{All Tests Pass?}
    K -->|No| M[Pipeline Fails - Fix Issues]
    K -->|Yes| N{Environment Approval}
    N -->|Approved| O[prefect_deploy_prod Matrix]
    N -->|Rejected| P[Deployment Stopped]
    O --> OA[ArgoCD: prefect-deploy-connector-prd]
    N -->|Approved| MK[publish_mkdocs]
    MK --> MKA[Upload docs to GCS PRD]
    OA --> T[Production Release Complete]
    MKA --> T
```

## Monitoring and Verification

### During Execution

**Integration Testing Stage**:
- Monitor Prefect UI for test deployment runs
- Check pipeline logs for errors
- Verify test results before approving deployment

**Approval Gate**:
- Review all test results
- Confirm timing is appropriate
- Notify stakeholders

**Production Deployment**:
- Watch deployment progress in Azure Pipelines
- Monitor Prefect UI for deployment creation
- Check for any deployment errors

### After Successful Deployment

**Immediate Verification**:

1. **Check Prefect UI** (Production):
   ```
   http://<prefect_vm_ip>:4200
   ```
   - Verify all deployments updated
   - Check deployment versions match git tag
   - Confirm schedules are active

2. **Verify Docker Images**:
   - Check GCP Artifact Registry for production-tagged images
   - Verify image digest matches expected version

3. **Test First Production Run**:
   - Manually trigger one deployment to verify
   - Monitor execution in Prefect UI
   - Verify data lands correctly in Snowflake production schemas

**Long-term Monitoring** (first 24 hours):
- Monitor scheduled runs
- Check for error notifications
- Verify data quality in Snowflake
- Watch for performance regressions
- Review Snowflake warehouse usage

### Failed Execution

**Integration Tests Failed**:
- **Impact**: Deployment stops before production
- **Action**: Fix connector issues, create new PR, merge to main, re-run CD pipeline with new tag

**Approval Timeout**:
- **Impact**: Deployment automatically rejected after 24 hours
- **Action**: Re-run pipeline with same or new tag

**Production Deployment Failed**:
- **Impact**: Some connectors may be deployed, others may fail
- **Action**: 
  1. Check which connectors failed in matrix logs
  2. Verify Prefect production state
  3. Fix issues and re-run pipeline
  4. Or roll back by deploying previous git tag

## Rollback Procedures

### Immediate Rollback (Same Day)

If a production deployment causes issues:

1. **Identify Last Good Release**:
   ```bash
   git tag --list --sort=-version:refname
   # Find previous version, e.g., v1.4.2
   ```

2. **Re-run CD Pipeline** with previous tag:
   - Parameter: `annotatedTagMessage: "Rollback to v1.4.2"`
   - Skip testing stage if urgent (use caution)
   - Get emergency approval from on-call manager

3. **Notify Stakeholders**:
   - Inform affected teams
   - Document rollback reason in JIRA
   - Schedule post-mortem

### Partial Rollback (Single Connector)

If only one connector is problematic:

1. **Disable Affected Schedules** in Prefect UI
2. **Create Hotfix PR**:
   - Revert connector changes
   - Merge to main
3. **Deploy via CI** to QA for testing
4. **Run CD Pipeline** with hotfix tag for production

## Security Considerations

### Production Access Control

**Azure DevOps Permissions**:
- Only `Production-Deployment-Approvers` group can approve
- Pipeline execution restricted to authorized service accounts

**Credential Management**:
- ArgoCD API token stored in **GCP Secret Manager** and fetched per-job at runtime — not stored in Azure DevOps variable groups
- GCP service account keys accessed via `gcp-secret-retrievers` variable group
- All secret pipeline variables marked `issecret=true` — masked in logs
- Separate GCP service accounts for STG (`prj-dgl-n-assets-secret-reader-sa-key`) and PRD (`prj-dgl-p-assets-secret-reader-sa-key`)

### Audit Trail

Every production release creates a complete audit trail:
- **Git Tags**: Version and release notes
- **Azure Pipelines Logs**: Full execution history
- **Approval Records**: Who approved and when
- **Prefect Deployment History**: Deployment versions and timing
- **Snowflake Query History**: All DDL/DML executed by pipelines

## Performance Optimization

### Parallel Matrix Execution

All connectors deploy simultaneously (up to agent pool limits), reducing total deployment time:
- Serial deployment: ~120 minutes (15 connectors × 8 min)
- Parallel deployment: ~20 minutes (max 8 min + overhead)

### Conditional Connector Skipping

Connectors without a `kustomization.yaml` are skipped automatically in every matrix job, so adding a new connector to the repo does not require pipeline changes — it is simply picked up once the file is added.

## Best Practices

### Before Running CD Pipeline

- Ensure all CI deployments to QA are tested
- Review all changes since last production release
- Prepare rollback plan
- Schedule deployment during low-traffic period
- Notify stakeholders of deployment window
- Ensure on-call engineers are available

### During Execution

- Monitor integration tests closely
- Review test results before approving
- Don't approve during critical business hours
- Keep stakeholders informed of progress

### After Deployment

- Verify first scheduled runs
- Monitor for 24 hours
- Check data quality reports
- Update release notes in documentation
- Conduct post-deployment review meeting

### Emergency Procedures

- Document on-call escalation path
- Keep previous release tag handy for rollback
- Test rollback procedure in QA periodically
- Maintain runbook for common failure scenarios


## Related Documentation

- [Pull Request Checks](pr_checks.md) - Pre-merge validation pipeline
- [Continuous Integration](ci.md) - Automatic QA deployment
- [YAML Style Guide](../style_guides/yaml.md) - Prefect deployment standards
- [Prefect Documentation](https://docs.prefect.io/) - Prefect orchestration
- [dlt Documentation](https://dlthub.com/docs/intro) - Data load tool

## Troubleshooting Guide

### Common Issues

**"Integration test failed"**:
- Check Prefect UI logs for specific error
- Verify source system connectivity
- Test credentials validity
- Review dlt pipeline code changes

**"Approval timeout"**:
- Check email for approval notification
- Verify approvers are in correct Azure AD group
- Re-run pipeline if necessary

**"Prefect deploy command failed"**:
- Validate `prefect.yaml` syntax
- Check Prefect API connectivity
- Verify deployment names follow conventions
- Review Docker image availability

**"Docker image not found"**:
- Check GCP Artifact Registry
- Verify image build step completed
- Check service account permissions
