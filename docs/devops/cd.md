# :material-rocket-launch: Continuous Delivery

The **Continuous Delivery** pipeline orchestrates production releases of **:simple-prefect: Prefect** deployments with comprehensive testing, approval gates, and version tagging.

This pipeline ensures that only thoroughly tested and approved changes reach the production Prefect environment, maintaining the highest standards for data pipeline reliability.

## Pipeline Overview

**Pipeline Name**: `Continuous Delivery – Release to PROD environment`

**Trigger**: Manual execution only (`trigger: none`)

**Agent Pool**: Azure DevOps hosted agents (`ubuntu-latest`)

**Repository**: Data Ingest Framework Repository

The pipeline executes in three stages: pre-deployment tasks (tagging), integration testing, and production deployment with approval gates.

!!! danger "Production Impact"
    This pipeline deploys to the **PRODUCTION** Prefect environment. All changes directly affect live data pipelines. Never bypass testing or approval steps.

## Pipeline Parameters

### Required Inputs

**git_tag**:
- Semantic version tag (e.g., `v1.2.3`, `v2.0.0-rc1`)
- Used to tag the release in Git
- Identifies which code version is deployed to production

**release_name**:
- Human-readable release description
- Documented in Git tag annotation
- Helps track releases in change logs

**Example**:
```yaml
git_tag: v1.5.0
release_name: Add BigQuery Emarsys connector for Poland and Czech Republic
```

## Stage 1: Pre-Deployment Tasks

### 🏷️ Tag and Push Release

**Job Name**: `tag_release`

**Purpose**: Creates an annotated Git tag for the release, providing version control and traceability.

**Execution Steps**:
```bash
# Configure Git
git config --global user.email "azure-pipelines@example.com"
git config --global user.name "Azure Pipelines"

# Create annotated tag
git tag -a v1.5.0 -m "Release v1.5.0 – Add BigQuery Emarsys Poland connector"

# Push to remote
git push origin v1.5.0
```

**Why Annotated Tags**: Annotated tags include release metadata (author, date, message) and are treated as full Git objects, unlike lightweight tags.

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

**Purpose**: Updates all Prefect connection blocks with current production credentials.

**Execution Steps**:

1. **Network Access**: Adds hosted agent IP to Production Prefect VM NSG
2. **Configure Prefect**: Connects to production instance
   ```bash
   prefect config set PREFECT_API_URL=http://<prefect_vm_ip>:4200/api
   ```
3. **Deploy Blocks**:
   ```bash
   python prefect/blocks.py
   ```
4. **Cleanup**: Removes NSG rule

**Prefect Blocks Deployed** (Production):
- **Docker Registry**: Azure Container Registry with production credentials
- **Snowflake**: Production data warehouse connection
- **BigQuery**: Production service accounts per country (12 countries)
- **GCS**: Google Cloud Storage for Adobe Analytics and Message Broker
- **Azure Blob Storage**: SAS tokens for Snowflake exports
- **API Keys**: Production keys for Adjust, Tagetik, Zenloop, Google Maps

**Environment Variables** (from Azure DevOps variable groups):
```yaml
Production-specific groups:
- vg-prefect-deployment (production VM IP)
- snowflake-dbt-credentials (production Snowflake)
- vg-prefect-bigquery-emarsys (production BigQuery keys)
- vg-prefect-gcs-adobe-analytics (production GCS)
- vg-prefect-gcs-message-broker (production GCS)
- ecom-blob-snowflake-export (production SAS tokens)
```

!!! warning "Credential Separation"
    Production credentials are completely separate from QA. Variable groups are environment-specific to prevent accidental cross-environment access.

## Stage 2: Testing Connectors

### 🧪 Integration Testing in Production-Like Environment

**Job Name**: `prefect_testing`

**Dependencies**: All jobs from Stage 1

**Container**: Custom DevOps runner image

**Strategy**: Matrix execution (one job per connector)

**Timeout**: 720 minutes (12 hours)

**Condition**: Only runs if connector matrix is not empty

**Purpose**: Validates all connectors with production credentials in a test environment before actual production deployment.

**Execution Steps Per Connector**:

1. **Checkout Tagged Release**:
   ```bash
   git checkout tags/v1.5.0
   ```
2. **Network Access**: Adds hosted agent IP to NSG
3. **Configure Prefect**: Connects to test environment
4. **Deploy Test Deployments**: Deploys `test_*` deployments
   ```bash
   prefect --no-prompt deploy -n 'test_*' \
     --prefect-file prefect/connectors/<connector>/prefect.yaml
   ```
5. **Run Integration Tests**: Executes tests concurrently
   ```bash
   python .azure-pipelines/scripts/run_deployments.py \
     --deployment "test_<connector>"
   ```
6. **Cleanup**: Removes NSG rule

**Test Environment**:
- Uses production credentials
- Isolated Prefect work queue (`fastlane`)
- Tests end-to-end pipeline functionality

**What Tests Verify**:
- Production credentials are valid
- Source system connectivity works
- Data extraction succeeds
- Snowflake loading completes
- Error handling functions correctly

!!! danger "Integration Test Failures"
    If any integration test fails, the pipeline **stops** before production deployment. This prevents broken connectors from reaching production. Investigate and fix issues before re-running.

## Stage 3: Production Deployment

### ⌛ Manual Approval Gate

**Job Name**: `wait_for_deployment_approval`

**Dependencies**: Stages 1 and 2 (pre-deployment and testing)

**Job Type**: Server job (no agent required)

**Timeout**: 1440 minutes (24 hours)

**Purpose**: Requires explicit human approval before production deployment.

**Approval Process**:

1. **Notification**: Azure DevOps sends email to `[DataHub]\Production-Deployment-Approvers` group
2. **Review Period**: Approvers have 24 hours to review and approve
3. **Approval Required**: At least one approver must explicitly approve
4. **Timeout Behavior**: Deployment is **rejected** if no approval within 24 hours

**What Approvers Should Verify**:
- All integration tests passed
- Release notes are clear and accurate
- Deployment timing is appropriate (avoid business-critical hours)
- Stakeholders are informed
- Rollback plan is documented

!!! info "Approval Best Practices"
    - Review integration test results in Prefect UI
    - Check for any failed test runs
    - Verify git tag matches expected release
    - Ensure on-call engineers are available
    - Confirm no conflicting deployments scheduled

### 🚀 Deploy to Production

**Job Name**: `prefect_deploy`

**Dependencies**: `wait_for_deployment_approval`

**Container**: Custom DevOps runner image

**Strategy**: Matrix execution (one job per connector)

**Condition**: Only runs after approval and if connector matrix is not empty

**Purpose**: Deploys production Prefect deployments for all connectors.

**Execution Steps Per Connector**:

1. **Checkout Tagged Release**:
   ```bash
   git checkout tags/v1.5.0
   ```
2. **Configure Prefect**: Connects to production environment
3. **Network Access**: Adds hosted agent IP to Production NSG
4. **Deploy Production Deployments**: Deploys `*_prod` and `*_prd` deployments
   ```bash
   # Deploy both naming conventions for backward compatibility
   prefect --no-prompt deploy -n '*_prod' \
     --prefect-file prefect/connectors/<connector>/prefect.yaml

   prefect --no-prompt deploy -n '*_prd' \
     --prefect-file prefect/connectors/<connector>/prefect.yaml
   ```
5. **Cleanup**: Removes NSG rule

**Deployment Environment**:
- `EXECUTION_ENV`: `prod`
- Prefect work pools: Production work queues per connector
- Target: Production Prefect instance

**What Gets Deployed**:
- All deployments ending with `_prod` or `_prd`
- Docker images with production configuration
- Production schedules activated

**Example Production Deployments**:
```yaml
# From prefect/connectors/bigquery_emarsys/prefect.yaml
- copy_bigquery_de_emarsys_prd
- copy_bigquery_at_emarsys_prd
- copy_bigquery_fr_emarsys_prd
- copy_bigquery_pl_emarsys_prd
- copy_bigquery_cz_emarsys_prd
```

## Pipeline Execution Flow

```mermaid
graph TD
    A[Manual Trigger with Parameters] --> B[tag_release]
    B --> C[list_connectors]
    B --> D[prefect_blocks]
    C --> E[Generate Connector Matrix]
    D --> F[Deploy Production Credentials]
    E --> G[prefect_testing Matrix]
    F --> G
    G --> H[Test Connector 1]
    G --> I[Test Connector 2]
    G --> J[Test Connector N]
    H --> K{All Tests Pass?}
    I --> K
    J --> K
    K -->|Yes| L[wait_for_deployment_approval]
    K -->|No| M[Pipeline Fails - Fix Issues]
    L --> N{Approved?}
    N -->|Yes| O[prefect_deploy Matrix]
    N -->|No/Timeout| P[Deployment Rejected]
    O --> Q[Deploy Connector 1 to PROD]
    O --> R[Deploy Connector 2 to PROD]
    O --> S[Deploy Connector N to PROD]
    Q --> T[Production Release Complete]
    R --> T
    S --> T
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
   - Check Azure Container Registry for production-tagged images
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
   - Parameters: `git_tag: v1.4.2`, `release_name: Rollback to v1.4.2`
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

**Network Security**:
- NSG rules are temporary and job-specific
- Random priorities (1100-1199) prevent conflicts
- Always cleaned up, even on failure

**Credential Management**:
- All secrets stored in Azure Key Vault
- Accessed via Azure DevOps variable groups
- Never logged or exposed in pipeline output
- Separate credentials for each environment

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

### Conditional Network Access

NSG rules are only created when needed and immediately deleted, minimizing security exposure.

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

## Future Enhancements (Commented Out)

The pipeline includes commented-out sections for:

**MkDocs Publishing to Azure Static Web App (PROD)**:
- Build and deploy documentation to production Static Web App
- Make release-specific docs available

**Why Commented Out**: Awaiting Static Web App infrastructure approval.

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

**"NSG rule creation failed"**:
- Check Azure subscription permissions
- Verify resource group and NSG names
- Check for conflicting rule priorities

**"Prefect deploy command failed"**:
- Validate `prefect.yaml` syntax
- Check Prefect API connectivity
- Verify deployment names follow conventions
- Review Docker image availability

**"Docker image not found"**:
- Check Azure Container Registry
- Verify image build step completed
- Check ACR permissions
