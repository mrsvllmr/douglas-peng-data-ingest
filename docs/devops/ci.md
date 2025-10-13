# :material-sync: Continuous Integration

The **Continuous Integration** pipeline automatically deploys approved **:simple-prefect: Prefect** deployments to the **QA environment** when pull requests are merged into the `main` branch.

This pipeline ensures that all connector changes are validated through integration testing before being deployed to the QA Prefect environment, providing a safe testing ground before production releases.

## Pipeline Overview

**Pipeline Name**: `Continuous Integration`

**Trigger**: Commits to the `main` branch (after PR merge)

**Batch Mode**: Disabled (`batch: false`) - each commit triggers a separate run

**Lock Behavior**: Sequential (`lockBehavior: sequential`) - prevents concurrent runs

**Agent Pool**: Azure DevOps hosted agents (`ubuntu-latest`)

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
- Builds and pushes image to Azure Container Registry
- Always tagged as `main`
- Only builds if dependencies changed

**Why Conditional**: Building Docker images is resource-intensive. Conditional execution saves time and ACR storage costs.

### 🔍 Detect Connector Changes

**Job Name**: `connector_changes`

**Dependencies**: `build_runner`

**Container**: Custom DevOps runner image

**Purpose**: Identifies which connectors have changed to deploy only affected deployments.

**Detection Logic**:
```bash
python .azure-pipelines/scripts/detect_connector_changes.py --base-branch HEAD^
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

**Dependencies**: `build_runner`, `connector_changes`

**Container**: Custom DevOps runner image

**Condition**: Only runs if connectors have changed

**Purpose**: Sets up Prefect QA environment with current credentials and connection blocks.

**Execution Steps**:

1. **Network Access**: Adds hosted agent IP to Azure VM NSG
2. **Configure Prefect**: Connects to QA Prefect instance
   ```bash
   prefect config set PREFECT_API_URL=http://<prefect_vm_ip>:4200/api
   prefect config set PREFECT_API_DEFAULT_LIMIT=500
   ```
3. **Deploy Prefect Blocks**: Updates credentials for all connectors
   ```bash
   python prefect/blocks.py
   ```
4. **Cleanup**: Removes NSG rule

**Prefect Blocks Deployed**:
- **Docker Registry Credentials**: Azure Container Registry
- **Snowflake Credentials**: Data warehouse connection
- **BigQuery Credentials**: Per-country service accounts (AT, BE, CH, CZ, DE, ES, FR, IT, LT, NL, PL, SK)
- **GCS Credentials**: Google Cloud Storage (Adobe Analytics, Message Broker)
- **Azure Blob Credentials**: SAS tokens for various storage accounts
- **API Keys**: Third-party services (Adjust, Tagetik, Zenloop, Google Maps, etc.)

**Environment Variables** (from Azure DevOps variable groups):
```yaml
- vg-prefect-deployment
- snowflake-dbt-credentials
- ecom-blob-snowflake-export
- vg-prefect-bigquery-emarsys
- vg-prefect-gcs-adobe-analytics
- vg-prefect-gcs-message-broker
```

!!! warning "Security Best Practice"
    NSG rules are created with random priorities (1100-1600) and unique job-based names to avoid conflicts. Rules are always deleted after use, even if the job fails.

## Stage 2: Deploy Connectors

### 🚀 Deploy to QA Environment

**Job Name**: `prefect_deploy`

**Dependencies**: All jobs from Stage 1

**Container**: Custom DevOps runner image

**Strategy**: Matrix execution (one job per changed connector)

**Timeout**: 60 minutes

**Condition**: Only runs if connector matrix is not empty

**Purpose**: Deploys QA-specific Prefect deployments for changed connectors.

**Execution Steps Per Connector**:

1. **Network Access**: Adds hosted agent IP to NSG
2. **Configure Prefect**: Connects to QA environment
3. **Deploy QA Deployments**: Deploys only `*_qa` deployments
   ```bash
   prefect --no-prompt deploy -n '*_qa' \
     --prefect-file prefect/connectors/<connector>/prefect.yaml
   ```
4. **Cleanup**: Removes NSG rule

**Deployment Environment**:
- `EXECUTION_ENV`: `qa`
- Prefect work pool: Connector-specific QA work queues
- Target: QA Prefect instance on Azure VM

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

## Pipeline Execution Flow

```mermaid
graph LR
    A[PR Merged to main] --> B[build_runner]
    B --> C{Image Changed?}
    C -->|Yes| D[Build and Push]
    C -->|No| E[Skip Build]
    D --> F[connector_changes]
    E --> F
    F --> G{Connectors Changed?}
    G -->|Yes| H[prepare_prefect_testing]
    G -->|No| I[Pipeline Complete - No Changes]
    H --> J[Deploy Blocks & Credentials]
    J --> K[prefect_deploy Matrix]
    K --> L[Deploy Connector 1 to QA]
    K --> M[Deploy Connector 2 to QA]
    K --> N[Deploy Connector N to QA]
    L --> O[Pipeline Complete]
    M --> O
    N --> O
```

## Monitoring and Verification

### Successful Execution

When the pipeline completes successfully:
- All changed connectors have their QA deployments updated in Prefect
- Docker images are available in Azure Container Registry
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
   - Check Azure Container Registry for new image tags
   - Tag format: `qa` (environment-based)

3. **Test Deployment Runs**:
   - Manually trigger a QA deployment
   - Monitor execution in Prefect UI
   - Verify data lands in Snowflake QA schemas

### Failed Execution

If the pipeline fails, common causes and resolutions:

**Build Runner Failed**:
- Docker build errors: Check Dockerfile syntax
- Missing dependencies: Verify `pyproject.toml`

**Connector Changes Failed**:
- Script error: Check Python script logic
- Git diff issues: Verify repository state

**Prepare Prefect Testing Failed**:
- Network access: Check NSG rule creation
- Prefect connection: Verify VM is running and accessible
- Blocks deployment: Check credential validity
- Missing secrets: Verify Azure DevOps variable groups

**Prefect Deploy Failed**:
- Deployment syntax errors: Validate `prefect.yaml`
- Docker push failed: Check ACR permissions
- Prefect API errors: Check Prefect server status

**Recovery Steps**:
1. Review pipeline logs for specific error messages
2. Check Prefect UI for deployment state
3. Verify network connectivity to Prefect VM
4. Re-run failed jobs if transient network issue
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

The CI pipeline uses multiple Azure DevOps variable groups:

### Variable Groups

**lock-ci-peng-data-ingest-framework**:
- Pipeline lock management variables

**vg-prefect-deployment**:
- `prefectvmip`: IP address of Prefect server VM
- `prefectrg`: Azure resource group name
- `prefectnsg`: Network Security Group name
- `prefectacrrepourl`, `prefectacruser`, `prefectacrpassword`: ACR credentials

**snowflake-dbt-credentials**:
- `PREFECT_SNOWFLAKE_PRIVATE_KEY`: Snowflake authentication key
- `PREFECT_SNOWFLAKE_PRIVATE_KEY_PASSPHRASE`: Key passphrase

**Connector-Specific Groups**:
- `vg-prefect-bigquery-emarsys`: BigQuery service account keys per country
- `vg-prefect-gcs-adobe-analytics`: GCS credentials
- `vg-prefect-gcs-message-broker`: GCS credentials
- `ecom-blob-snowflake-export`: Azure Blob SAS tokens

### Security Best Practices

- **Never log secrets**: Environment variables are masked in logs
- **Minimal permissions**: Service accounts have least privilege access
- **Rotation schedule**: Credentials are rotated quarterly
- **Separate environments**: QA and PROD use different credentials

## Performance Optimization

### Selective Deployment

Only changed connectors are deployed, reducing average pipeline time from ~45 minutes (all connectors) to ~10 minutes (typical single connector).

### Conditional Image Build

Docker image builds only when dependencies change, saving 5-8 minutes on most runs.

### Parallel Matrix Execution

Multiple connectors deploy in parallel when changed together, maximizing throughput.

## Future Enhancements (Commented Out)

The pipeline includes commented-out sections for:

**MkDocs Publishing to Azure Static Web App (QA)**:
- Build documentation from `main` branch
- Deploy to QA Static Web App environment
- Make docs accessible via web interface

**Why Commented Out**: Awaiting final approval on Static Web App configuration.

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
