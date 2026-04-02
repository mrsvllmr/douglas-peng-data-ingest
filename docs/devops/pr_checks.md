# :material-check-circle: Pull Request Checks

The **Pull Request Checks** pipeline ensures that all changes to **:simple-prefect: Prefect** deployments and **dlt** connectors meet quality, security, and compliance standards before being merged into the `main` branch.

This pipeline automatically validates code quality, syntax, deployment naming conventions, and runs integration tests on changed connectors to catch errors early and prevent production issues.

## Pipeline Overview

**Pipeline Name**: `Pull Request Checks`

**Trigger**: Pull requests to the `main` branch

**Agent Pool**: `kube-base-agent`

**Repository**: Data Ingest Framework Repository

The pipeline consists of two main stages: preparation/validation checks and integration testing of changed connectors.

## Stage 1: Prepare and Check

### 🛠️ Build Docker Runner Image

**Job Name**: `build_runner`

**Purpose**: Creates or reuses a containerized environment with all necessary tools (Python, Prefect, dlt, ruff, yamllint, mkdocs).

**Conditional Build Logic**:
```bash
# Image is rebuilt only if these files changed:
- .azure-pipelines/config/Dockerfile
- pyproject.toml

# Otherwise, uses existing 'main' tag
```

**Output**: Sets the `runnerTag` variable (`main` or PR ID) used by all downstream jobs.

**Container Registry**: `europe-west4-docker.pkg.dev/prj-dgl-c-assets/containers/datahub-peng-dif-devops-runner`

!!! info "Efficient Resource Usage"
    By conditionally building the Docker image only when dependencies change, we significantly reduce pipeline execution time and registry storage costs.

### 🛠️ Build Docker Image for Argo Runner

**Job Name**: `build_argo_runner`

**Purpose**: Builds and pushes the `prefect-connector-runner` Docker image tagged for this PR (`pr-{PR_ID}`). This image is used by the Kubernetes Jobs created by ArgoCD to run `prefect deploy` inside the cluster.

**Execution Steps**:

1. Set the image tag to `pr-{PR_ID}`
2. Log in to GCP Artifact Registry
3. Build and push:
   ```bash
   docker-buildx \
     --file prefect/runner/Dockerfile \
     --tag "${ARGO_RUNNER_IMAGE}:pr-{PR_ID}" \
     --push .
   ```

**Image**: `{gcp-docker-container-repository}/prefect-connector-runner:pr-{PR_ID}`

!!! note
    `build_argo_runner` runs in parallel with `build_runner` — it has no dependency on it. Both start at pipeline trigger.

### 📣 Update Pull Request Status

**Job Name**: `update_pr_status`

**Dependencies**: `build_runner`

**Purpose**: Posts real-time status updates to the pull request, informing reviewers about pipeline progress.

**Execution Steps**:
1. **Post Status**: Calls Azure DevOps REST API (`set_pr_status.py`) to update PR status

**Why This Matters**: Provides visibility into pipeline execution directly in the PR interface, helping reviewers track progress without navigating to Azure Pipelines.

### 🔦 Check Commit Messages

**Job Name**: `check_commit_messages`

**Dependencies**: `build_runner`

**Container**: Custom DevOps runner image

**Purpose**: Validates that all commits in the PR follow the [Conventional Commits](https://www.conventionalcommits.org/) specification, which is required for Commitizen to correctly determine version bumps.

**Validation**:
```bash
cz check --rev-range origin/main..HEAD
```

**Common Issues**:
- Missing type prefix (`feat:`, `fix:`, `chore:`, etc.)
- Breaking change not marked with `!` or `BREAKING CHANGE:` footer
- Commit message body not separated from subject by a blank line

### 📇 Check PR Naming Compliance

**Job Name**: `check_pr_naming`

**Purpose**: Validates that pull request titles and branch names follow established conventions. Runs independently without waiting for `build_runner`.

**Validation Rules**:

**Pull Request Title Pattern**:
```regex
\[SNFL-[0-9]{4}\]( \[!SH\])? [A-Z].*
```

- Must start with `[SNFL-XXXX]` (4-digit Jira ticket number)
- Optional `[!SH]` flag for self-hosted runner requirements
- Must have a capitalized description

**Branch Name Pattern**:
```regex
^refs/heads/SNFL-[0-9]{4}-?
```

- Must start with `SNFL-` followed by a 4-digit number
- Can have optional descriptive suffix after dash

**Examples**:
```yaml
# ✅ Valid
[SNFL-1234] Add BigQuery Emarsys connector for Poland
refs/heads/SNFL-1234-add-emarsys-pl

# ❌ Invalid
[snfl-1234] add connector              # Lowercase
Add connector [SNFL-1234]              # Wrong position
refs/heads/feature/add-connector       # Wrong pattern
```

### 🕵️ YAML Linting

**Job Name**: `yamllint`

**Dependencies**: `build_runner`

**Container**: Custom DevOps runner image

**Purpose**: Validates all YAML files (including `prefect.yaml`) for syntax errors and formatting consistency.

**Validation Process**:
```bash
# Detect changed YAML files
git diff --name-only --diff-filter=ACMR origin/main HEAD -- '*.yaml' '*.yml'

# Lint files
yamllint -d relaxed <changed_files>
```

**Common Issues Caught**:
- Inconsistent indentation
- Missing colons or quotes
- Invalid YAML syntax
- Anchor/reference errors

For detailed YAML guidelines, see the [YAML Style Guide](../style_guides/yaml.md).

### 🕵️ Python Linting with Ruff

**Job Name**: `ruff`

**Dependencies**: `build_runner`

**Container**: Custom DevOps runner image

**Purpose**: Ensures Python code (dlt pipelines, Prefect flows) follows best practices and catches potential errors.

**Validation Process**:
```bash
# Detect changed Python files
git diff --name-only --diff-filter=ACMR origin/main HEAD -- '*.py'

# Lint with ruff
ruff check <changed_files> \
  --config pyproject.toml \
  --unsafe-fixes \
  --output-format azure \
  --verbose
```

**What Ruff Checks**:
- Code style violations (PEP 8)
- Unused imports and variables
- Potential bugs and anti-patterns
- Security issues
- Type hints consistency

**Output Format**: Azure Pipelines native format for inline code annotations.

### 📖 Validate MkDocs

**Job Name**: `validate_mkdocs`

**Dependencies**: `build_runner`

**Container**: Custom DevOps runner image

**Purpose**: Validates documentation builds correctly without broken links or syntax errors.

**Command**:
```bash
mkdocs build --strict
```

**Strict Mode Checks**:
- Broken internal links
- Missing referenced files
- Invalid Markdown syntax
- Configuration errors
- Malformed admonitions

### 📇 Validate Prefect Deployment Names

**Job Name**: `validate_prefect_deployments`

**Dependencies**: `build_runner`

**Container**: Custom DevOps runner image

**Purpose**: Enforces deployment naming conventions to ensure consistency across all connectors.

**Validation Logic**:
```bash
# Detect changed prefect.yaml files
git diff --name-only --diff-filter=ACMR origin/main HEAD -- '**/prefect.yaml'

# Validate deployment names
python .azure-pipelines/scripts/validate_prefect_deployment_names.py <files>
```

**Required Patterns**:
- Production: Must end with `_prd` or `_prod`
- QA: Must end with `_qa`
- Integration Tests: Must start with `test_`

**Examples**:
```yaml
# ✅ Valid
copy_bigquery_de_emarsys_prd
copy_bigquery_at_emarsys_qa
test_bigquery_emarsys

# ❌ Invalid
bigquery_emarsys_de              # Missing suffix
emarsys_production_de            # Wrong format
```

For detailed naming conventions, see the [YAML Style Guide](../style_guides/yaml.md).

### 🔍 Detect Connector Changes

**Job Name**: `connector_changes`

**Dependencies**: `build_runner`

**Container**: Custom DevOps runner image

**Purpose**: Identifies which connectors have changed to run targeted integration tests.

**Detection Logic**:
```bash
# Generate matrix of changed connectors
python .azure-pipelines/scripts/detect_connector_changes.py --base-branch origin/main
```

**Output**: JSON matrix of connectors and their `prefect.yaml` files for parallel testing:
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

**Why This Matters**: Only connectors with actual code changes are tested, significantly reducing pipeline execution time.

### 🥁 Prepare Prefect Testing

**Job Name**: `prepare_prefect_testing`

**Dependencies**: `build_runner`, `build_argo_runner`, `connector_changes`

**Container**: Custom DevOps runner image

**Condition**: Only runs if connectors have changed

**Purpose**: Deploys shared Prefect credential blocks (global `blocks.py`) via ArgoCD before connector-specific testing begins.

**Execution Steps**:

1. **Fetch ArgoCD token**: Retrieves `argo-api-token` from GCP Secret Manager using the step template `.azure-pipelines/templates/steps/fetch-gcp-secret.yml`
2. **Sync global blocks app**: Triggers ArgoCD to sync `prefect-blocks-{PR_ID}-stg`, which runs a Kubernetes Job executing `prefect/blocks.py`

**ArgoCD app**: `prefect-blocks-{PR_ID}-stg`

**Secret management**: The ArgoCD API token is fetched per-job from GCP Secret Manager rather than from an Azure DevOps variable group. This avoids cross-stage secret propagation and keeps the token out of pipeline variable output.

!!! info "Why ArgoCD instead of direct Prefect CLI?"
    ADO pipeline agents are not permitted to communicate directly with Prefect server or the cluster applications. Deployments are delegated to ArgoCD, which creates Kubernetes Jobs inside the cluster to perform the actual work.

### 🧪 Unit Tests (pytest)

**Job Name**: `pytest`

**Dependencies**: `connector_changes`

**Strategy**: Matrix execution (one job per changed connector)

**Condition**: Only runs if connector matrix is not empty

**Purpose**: Runs unit and integration tests for changed connectors using `pytest`, in parallel with the ArgoCD-based Prefect deploy jobs.

**Execution Steps Per Connector**:

1. Check whether a `tests/` directory exists for the connector — skip if not
2. Install `.NET Core SDK` (required for `PublishCodeCoverageResults@2`)
3. Install `uv` package manager
4. Restore `uv` cache
5. Install connector dependencies: `uv sync --group {connector_name}`
6. Run tests:
   ```bash
   uv run pytest prefect/connectors/{connector_name}/tests \
     --junitxml=test-results-{connector_name}.xml \
     --cov=prefect/connectors/{connector_name} \
     --cov-report=xml \
     --cov-report=html
   ```
7. Publish test results and code coverage to Azure Pipelines
8. Prune `uv` cache

**Test results**: Published to Azure Pipelines and visible in the PR summary under the **Tests** tab.

## Stage 2: Testing Connectors

### ⏫ Deploy Test Deployments

**Job Name**: `prefect_deploy`

**Strategy**: Matrix execution (one job per changed connector)

**Condition**: Only runs if connector matrix is not empty

**Purpose**: Deploys `test_*` Prefect deployments for each changed connector via ArgoCD.

**Execution Steps Per Connector**:

1. **Check for `kustomization.yaml`**: Connectors without this file are skipped
2. **Fetch ArgoCD token**: Retrieves `argo-api-token` from GCP Secret Manager
3. **Sync deploy app**: Triggers ArgoCD to sync `prefect-deploy-{connector}-{PR_ID}-stg`, which runs a Kubernetes Job executing `prefect deploy -n "test_*"`

**ArgoCD app**: `prefect-deploy-{connector-name}-{PR_ID}-stg`

### ⚗️ Run Integration Tests

**Job Name**: `prefect_testing`

**Dependencies**: `prefect_deploy`

**Strategy**: Matrix execution (one job per changed connector)

**Timeout**: 720 minutes (12 hours)

**Condition**: Only runs if connector matrix is not empty

**Purpose**: Deploys connector-specific Prefect Blocks and then runs the `test_*` flow via ArgoCD for each changed connector.

**Execution Steps Per Connector**:

1. **Check for `kustomization.yaml` and `blocks.py`**: Connectors missing either file are skipped
2. **Fetch ArgoCD token**: Retrieves `argo-api-token` from GCP Secret Manager
3. **Sync connector blocks app**: Triggers `prefect-blocks-{connector}-{PR_ID}-stg` to register connector-specific credential blocks
4. **Sync test run app**: Triggers `prefect-test-{connector}-{PR_ID}-stg` to execute the `test_*` flow runs and wait for completion

**ArgoCD apps**:

| App | Purpose |
|---|---|
| `prefect-blocks-{connector}-{PR_ID}-stg` | Runs connector `blocks.py` |
| `prefect-test-{connector}-{PR_ID}-stg` | Runs `test_*` deployments |

**Test Environment**:
- `EXECUTION_ENV`: `test`
- Prefect work queue: `fastlane`
- Isolated from STG and PRD environments

**What Tests Verify**:
- Source system connectivity
- dlt pipeline execution
- Data extraction and loading
- Schema validation
- Error handling

!!! danger "Integration Test Failures"
    If integration tests fail, the PR cannot be merged. Review connector logs in Prefect UI and fix issues before requesting re-review.

## Pipeline Execution Flow

```mermaid
graph TD
    A[PR Created] --> B[build_runner]
    A --> BA[build_argo_runner]
    B --> U[update_pr_status]
    B --> CC[check_commit_messages]
    B --> E[yamllint]
    B --> F[ruff]
    B --> G[validate_mkdocs]
    B --> H[validate_prefect_deployments]
    B --> I[connector_changes]
    A --> D[check_pr_naming]
    I --> J[pytest per connector]
    I --> K[prepare_prefect_testing]
    BA --> K
    K --> KA[ArgoCD: prefect-blocks-PR_ID-stg]

    U --> L{All Checks Pass?}
    CC --> L
    D --> L
    E --> L
    F --> L
    G --> L
    H --> L
    K --> L
    J --> L

    L -->|Yes| M[testing_connectors stage]
    M --> N[prefect_deploy per connector]
    N --> NA[ArgoCD: prefect-deploy-connector-PR_ID-stg]
    NA --> O[prefect_testing per connector]
    O --> OA[ArgoCD: prefect-blocks-connector-PR_ID-stg]
    OA --> OB[ArgoCD: prefect-test-connector-PR_ID-stg]
    OB --> P{Tests Pass?}
    P -->|Yes| Q[Ready for Review]
    P -->|No| R[Fix Issues and Push]
    L -->|No| R
    R --> A
```

## Understanding Check Results

### ✅ All Checks Passed

When all checks and tests pass:
- Green checkmarks appear in Azure DevOps PR interface
- Integration tests completed successfully
- PR is ready for peer review

### ❌ Check Failed

Common failures and solutions:

**Commit Messages Failed**:
- Add type prefix: `feat:`, `fix:`, `chore:`, etc.
- Mark breaking changes with `!` (e.g. `feat!:`) or `BREAKING CHANGE:` footer
- Separate subject from body with a blank line

**PR Naming Failed**:
- Update PR title: `[SNFL-XXXX] Capitalized description`
- Rename branch: `SNFL-XXXX-descriptive-name`

**YAML Linting Failed**:
- Fix indentation (must be 2 spaces)
- Check YAML anchor/reference syntax
- Review error messages for specific line numbers

**Ruff Failed**:
- Fix Python code style violations
- Remove unused imports
- Address type hint issues
- Run `ruff check --fix` locally

**MkDocs Validation Failed**:
- Fix broken internal links
- Verify all referenced files exist
- Check Markdown syntax

**Prefect Deployment Naming Failed**:
- Ensure deployment names end with `_prd`, `_prod`, or `_qa`
- Or prefix integration tests with `test_`
- Review [YAML Style Guide](../style_guides/yaml.md)

**Integration Tests Failed**:
- Check Prefect UI for detailed error logs
- Verify connector configuration
- Test source system connectivity
- Review dlt pipeline code

## Best Practices

### Before Creating a PR

- Run `yamllint` locally on modified YAML files
- Run `ruff check` on changed Python files
- Build documentation locally: `mkdocs build --strict`
- Test connector changes locally with dlt
- Ensure deployment names follow conventions

### During PR Review

- Review all check outputs, even if they passed
- Examine integration test logs in Prefect UI
- Verify connector-specific configurations
- Check for security implications (credentials, API keys)

### When Checks Fail

- Read error messages carefully
- Run failing checks locally to debug
- Don't bypass checks or request manual merges
- Ask for help if stuck

## Related Documentation

- [YAML Style Guide](../style_guides/yaml.md) - Prefect deployment configuration standards
- [Continuous Integration](ci.md) - Automatic QA deployment pipeline
- [Continuous Delivery](cd.md) - Production release pipeline
- [Prefect Documentation](https://docs.prefect.io/) - Prefect workflow orchestration
- [dlt Documentation](https://dlthub.com/docs/intro) - Data load tool framework
