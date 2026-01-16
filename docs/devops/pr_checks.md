# :material-check-circle: Pull Request Checks

The **Pull Request Checks** pipeline ensures that all changes to **:simple-prefect: Prefect** deployments and **dlt** connectors meet quality, security, and compliance standards before being merged into the `main` branch.

This pipeline automatically validates code quality, syntax, deployment naming conventions, and runs integration tests on changed connectors to catch errors early and prevent production issues.

## Pipeline Overview

**Pipeline Name**: `Pull Request Checks`

**Trigger**: Pull requests to the `main` branch

**Agent Pool**: Azure DevOps hosted agents (`ubuntu-latest`)

**Repository**: Data Ingest Framework Repository

The pipeline consists of two main stages: preparation/validation checks and integration testing of changed connectors.

## Stage 1: Prepare and Check

### 📣 Update Pull Request Status

**Job Name**: `update_pr_status`

**Purpose**: Posts real-time status updates to the pull request, informing reviewers about pipeline progress.

**Execution Steps**:
1. **Setup Python**: Installs Python 3.11
2. **Install Dependencies**: Installs `requests` and `tenacity` for API communication
3. **Post Status**: Calls Azure DevOps REST API to update PR status

**Why This Matters**: Provides visibility into pipeline execution directly in the PR interface, helping reviewers track progress without navigating to Azure Pipelines.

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
    By conditionally building the Docker image only when dependencies change, we significantly reduce pipeline execution time and Azure Container Registry storage costs.

### 📇 Check PR Naming Compliance

**Job Name**: `check_pr_naming`

**Purpose**: Validates that pull request titles and branch names follow established conventions.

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

**Dependencies**: `build_runner`, `connector_changes`

**Container**: Custom DevOps runner image

**Condition**: Only runs if connectors have changed

**Purpose**: Sets up Prefect environment and credentials for integration testing.

**Execution Steps**:

1. **Network Access**: Temporarily adds hosted agent IP to Azure VM Network Security Group
2. **Configure Prefect**: Sets Prefect API URL to connect to test environment
3. **Deploy Prefect Blocks**: Uploads credentials for all data source connectors (BigQuery, GCS, Snowflake, etc.)
4. **Cleanup**: Removes hosted agent IP from NSG

**Environment Variables** (from Azure DevOps variable groups):
- Snowflake credentials
- BigQuery service account keys (per country)
- GCS credentials
- Azure Blob Storage SAS tokens
- Third-party API keys (Adjust, Tagetik, Zenloop, etc.)

!!! warning "Security Consideration"
    Network Security Group rules are dynamically created with random priorities and immediately cleaned up after use to minimize security exposure.

## Stage 2: Testing Connectors

### 🧪 Integration Testing

**Job Name**: `prefect_testing`

**Dependencies**: All jobs from Stage 1

**Container**: Custom DevOps runner image

**Strategy**: Matrix execution (one job per changed connector)

**Timeout**: 720 minutes (12 hours)

**Condition**: Only runs if connector matrix is not empty

**Purpose**: Runs end-to-end integration tests for changed connectors in an isolated Prefect test environment.

**Execution Steps Per Connector**:

1. **Network Access**: Adds hosted agent IP to NSG (with unique Job ID in rule name)
2. **Configure Prefect**: Connects to test environment
3. **Deploy Test Deployments**: Deploys only `test_*` deployments
   ```bash
   prefect --no-prompt deploy -n 'test_*' --prefect-file prefect/connectors/<connector>/prefect.yaml
   ```
4. **Run Integration Tests**: Executes all test deployments concurrently
   ```bash
   python .azure-pipelines/scripts/run_deployments.py --deployment "test_<connector>"
   ```
5. **Cleanup**: Removes NSG rule

**Test Environment**:
- `EXECUTION_ENV`: `test`
- Separate Prefect work queue: `fastlane`
- Isolated from QA and PROD environments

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
    A[PR Created] --> B[update_pr_status]
    B --> C[build_runner]
    C --> D[check_pr_naming]
    C --> E[yamllint]
    C --> F[ruff]
    C --> G[validate_mkdocs]
    C --> H[validate_prefect_deployments]
    C --> I[connector_changes]
    I --> J[prepare_prefect_testing]

    D --> K{All Checks Pass?}
    E --> K
    F --> K
    G --> K
    H --> K
    J --> K

    K -->|Yes| L[testing_connectors]
    L --> M[prefect_testing per connector]
    M --> N{Tests Pass?}
    N -->|Yes| O[Ready for Review]
    N -->|No| P[Fix Issues and Push]
    K -->|No| P
    P --> A
```

## Understanding Check Results

### ✅ All Checks Passed

When all checks and tests pass:
- Green checkmarks appear in Azure DevOps PR interface
- Integration tests completed successfully
- PR is ready for peer review

### ❌ Check Failed

Common failures and solutions:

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
