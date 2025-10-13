# :material-git: Git Workflow – Trunk-Based Development

This guide outlines the **:material-git: Git workflow** for our Data Ingest Framework repository, following **trunk-based development** principles with **feature flag-driven releases**.

This workflow ensures rapid integration, continuous testing, and controlled production rollouts through Prefect deployment configurations and feature flags, eliminating the need for long-lived release branches.

## 💪 Motivation

Our Data Ingest Framework has adopted **trunk-based development** to maximize development velocity and minimize integration complexity.

Unlike traditional Git workflows with multiple long-lived branches (`qa`, `prod`, release branches), trunk-based development emphasizes:

### Continuous Integration

All developers work from a single source of truth - the `main` branch - ensuring changes are integrated frequently (multiple times per day) rather than accumulated in isolated branches.

### Feature Flags for Release Management

Instead of using separate release branches, production rollouts are controlled through **Prefect deployment configurations** and **feature flags**. This allows:

- Completed features to be merged immediately to `main`
- Production deployments to selectively enable/disable connectors or specific configurations
- Gradual rollout of new functionality without code branching
- Instant rollback by toggling feature flags rather than reverting commits

### Reduced Complexity

Traditional workflows require:

- Managing merge conflicts between `qa` → `release` → `prod`
- Tracking which features exist in which branches
- Cherry-picking commits between branches
- Coordinating release schedules across teams

Trunk-based development eliminates these overheads by treating `main` as the single deployable branch at all times.

!!! success "Why This Works for Data Ingestion"
    Data pipelines are well-suited for feature flag-based releases because:

    - Each connector operates independently
    - Prefect deployments can be enabled/disabled individually
    - Testing happens in isolated QA work pools
    - Production rollout is gradual (country by country, table by table)
    - Rollback is immediate (disable deployment schedule)

## 🌱 Branch Structure

### :material-source-branch-plus: Main Branch (`main`)

**The only long-lived branch** in the repository. All development flows through `main`.

- Represents the **current state** of the codebase
- Always deployable (all tests must pass)
- Protected with branch policies (PR required, CI checks, code review)
- Deployed automatically to **QA environment** on merge
- Deployed manually to **PROD environment** via tagged releases

!!! info "Main Branch is Always Production-Ready"
    Every commit to `main` must pass all quality gates (tests, linting, integration tests). If a commit breaks production, it's either:

    - Fixed forward with a hotfix PR
    - Feature-flagged off in production deployments
    - Never reverted (unless absolutely critical)

### :material-source-branch: Feature Branches

Short-lived branches created from `main` for individual features, bug fixes, or configuration changes.

**Lifecycle**: Created → Developed → PR → Merged → Deleted (typically within 1-3 days)

**Naming Convention**: `SNFL-XXXX` (Jira ticket number), optionally with suffix `SNFL-XXXX-descriptive-name`

**Examples**:
```
SNFL-1234
SNFL-5678-add-emarsys-poland
SNFL-9012-fix-bigquery-cursor
```

!!! danger "Short-Lived Feature Branches"
    Feature branches should exist for the **minimum time possible** (ideally < 24 hours). Long-lived feature branches:

    - Accumulate merge conflicts
    - Delay integration testing
    - Hide incompatibilities with other features
    - Violate trunk-based development principles

    If a feature requires longer development, use **feature flags** to hide incomplete functionality rather than keeping the branch open.

## ⚙️ Development Workflow

### :fontawesome-solid-1: Start a New Feature

**Create Feature Branch**: Always branch from the latest `main`.

```sh title="Creating new feature branch"
git checkout main
git pull origin main
git checkout -b SNFL-XXXX # Jira ticket number
```

!!! tip "Pull Latest Changes"
    Always pull the latest `main` before creating a feature branch. In trunk-based development, `main` changes frequently - staying up-to-date prevents integration issues.

**Develop and Test Locally**: Use your local development environment or the Prefect test environment (`EXECUTION_ENV=test`).

### :fontawesome-solid-2: Open Pull Request to `main`

**Create Pull Request**: Once the feature is ready, open a PR from your feature branch to `main`.

**PR Requirements** (enforced by branch policy):

- Branch name follows `SNFL-XXXX` pattern
- PR title starts with `[SNFL-XXXX] Capitalized description`
- All CI checks pass (yamllint, ruff, mkdocs validation, Prefect deployment validation)
- At least one peer review approval
- All comments resolved

**Automatic PR Checks** (see [PR Checks documentation](pr_checks.md)):

- YAML syntax validation
- Python code linting with ruff
- Prefect deployment naming validation
- Integration tests for changed connectors
- MkDocs build validation

**Set to Autocomplete**: Configure the PR to automatically merge when all requirements are met.

!!! tip "Rebase Before Opening PR"
    Rebase your feature branch onto the latest `main` before opening the PR to ensure clean integration:

    ```sh
    git fetch origin
    git rebase origin/main
    ```

    This prevents merge conflicts and keeps git history linear.

**Code Review**: All team members are responsible for reviewing PRs. Focus on:

- Code quality and best practices
- Prefect deployment configurations
- Feature flag usage
- Potential production impact
- Security implications (credentials, API keys)

### :fontawesome-solid-3: Merge to `main` (Squash Merge)

**Squash and Merge**: Upon approval, the PR is merged using **squash merge**.

This condenses all feature branch commits into a single commit on `main`, keeping history clean and making rollback easier if needed.

<figure markdown>
![Squash merge](./assets/squash-merge.png){ width="300px" }
<figcaption>Squash merge creates single commit on main</figcaption>
</figure>

**Automatic QA Deployment**: Merging to `main` automatically triggers the [Continuous Integration pipeline](ci.md), which:

- Builds Docker images for changed connectors
- Deploys Prefect blocks with QA credentials
- Updates QA Prefect deployments (`*_qa`)
- Runs integration tests

**Delete Feature Branch**: After merge, the feature branch is automatically deleted to prevent clutter.

### :fontawesome-solid-4: Test in QA Environment

**Verify QA Deployment**: After the CI pipeline completes, verify your changes in the QA Prefect environment:

1. Check Prefect UI for updated deployments
2. Manually trigger QA deployment to test end-to-end
3. Verify data quality in Snowflake QA schemas
4. Monitor execution logs for errors

**Integration Testing**: Test how your changes interact with other recent features. Since `main` is continuously updated, QA environment reflects the latest integrated state.

!!! warning "QA is Always Latest Main"
    The QA environment always reflects the current `main` branch. If another feature is merged while you're testing, QA will automatically update. This is intentional - continuous integration reveals conflicts early.

### :fontawesome-solid-5: Feature Flag Configuration

**Enable in Production**: To release your feature to production, configure it in `prefect.yaml` with appropriate feature flags.

**Feature Flag Patterns**:

**Deployment-Level Flags** (Schedule activation):
```yaml
deployments:
  - name: copy_bigquery_pl_emarsys_prd
    schedules:
      - cron: "45 0 * * *"
        timezone: "Europe/Berlin"
        active: true  # 🚩 Feature flag: set to false to disable
```

**Table-Level Flags** (Selective table ingestion):
```yaml
parameters:
  config:
    bigquery_config:
      tables:
        - table_name: new_table
          write_disposition: append
          # 🚩 Feature flag: remove or comment out to disable
```

**Country-Specific Flags** (Gradual rollout):
```yaml
# 🚩 Enable Poland first
- name: copy_bigquery_pl_emarsys_prd
  schedules:
    - active: true

# 🚩 Keep other countries disabled during testing
- name: copy_bigquery_de_emarsys_prd
  schedules:
    - active: false
```

**Environment Variables** (Runtime configuration):
```python
# In Python code
FEATURE_ENABLED = os.getenv("ENABLE_NEW_CURSOR_LOGIC", "false").lower() == "true"

if FEATURE_ENABLED:
    # New logic
else:
    # Old logic
```

### :fontawesome-solid-6: Production Release

**Manual CD Pipeline**: Production releases are triggered manually via the [Continuous Delivery pipeline](cd.md).

**Release Process**:

1. **Tag the Release**: Choose a semantic version tag and release name
   ```
   git_tag: v1.5.0
   release_name: Add BigQuery Emarsys Poland connector
   ```

2. **Integration Testing**: Pipeline runs full integration tests with production credentials in isolated test environment

3. **Approval Gate**: At least one production approver must review and approve (24-hour timeout)

4. **Deploy to PROD**: All connectors are deployed to production Prefect environment
   - Deployments with `active: true` schedules will run automatically
   - Deployments with `active: false` schedules are deployed but dormant (manual trigger only)

**Gradual Rollout Strategy**:

```yaml
# Week 1: Deploy with schedule disabled
- name: copy_bigquery_pl_emarsys_prd
  schedules:
    - active: false  # 🚩 Manual testing only

# Week 2: Enable for one country
- name: copy_bigquery_pl_emarsys_prd
  schedules:
    - active: true  # 🚩 Poland goes live

# Week 3: Roll out to all countries
- name: copy_bigquery_de_emarsys_prd
  schedules:
    - active: true  # 🚩 Germany goes live
- name: copy_bigquery_at_emarsys_prd
  schedules:
    - active: true  # 🚩 Austria goes live
```

!!! success "Feature Flags Enable Safe Releases"
    With feature flags, you can:

    - Deploy code to production without activating it
    - Test in production with manual triggers before enabling schedules
    - Roll out country-by-country or table-by-table
    - Instantly disable problematic features without code changes
    - Run A/B tests or canary deployments

## 🔧 Special Scenarios

### Hotfixes

**Urgent Production Fixes**: For critical bugs in production:

1. **Create Hotfix Branch** from `main`:
   ```sh
   git checkout main
   git pull origin main
   git checkout -b SNFL-XXXX-hotfix
   ```

2. **Fix and Test**: Develop fix, test locally and in test environment

3. **Fast-Track PR**: Open PR with `[HOTFIX]` prefix in title

   - Reviewers should prioritize
   - Can bypass non-critical checks with approval
   - Must still pass integration tests

4. **Merge and Deploy**:

   - Merge to `main` (automatic QA deployment)
   - Immediately trigger CD pipeline for production
   - Monitor closely after deployment

**Feature Flag Hotfix** (preferred when possible):
```yaml
# Disable problematic deployment immediately
- name: copy_bigquery_pl_emarsys_prd
  schedules:
    - active: false  # 🚩 Disabled due to data quality issue SNFL-1234
```

### Reverting Changes

**Avoid Reverts**: In trunk-based development, reverting is a last resort.

**Preferred Approaches** (in order):

1. **Feature Flag Disable**: Turn off problematic feature via schedule or table configuration
2. **Fix Forward**: Create a new PR with the fix
3. **Configuration Rollback**: Deploy previous `prefect.yaml` version
4. **Git Revert**: Only for catastrophic failures that can't be feature-flagged

**If Revert is Necessary**:
```sh
git revert <commit-hash>
git push origin main
```

This creates a new commit that undoes the changes, preserving history.

### Large Features (Multi-Day Development)

**Use Feature Flags from Day One**: For features requiring extended development:

1. **Merge Incrementally**: Break work into small PRs, merge to `main` frequently
2. **Hide Behind Flags**: Keep new deployments with `active: false` or new tables commented out
3. **Test Continuously**: Use manual triggers in QA to test incomplete features
4. **Enable When Ready**: Flip flags once feature is complete

**Example - Adding New Connector**:
```yaml
# Day 1: Initial connector code (merged to main)
# Deployment disabled via schedule flag
- name: copy_salesforce_de_prd
  schedules:
    - active: false  # 🚩 Under development

# Day 3: Add more tables (merged to main)
# Still disabled
- name: copy_salesforce_de_prd
  parameters:
    config:
      tables:
        - table_name: accounts  # New
        - table_name: contacts  # New
  schedules:
    - active: false  # 🚩 Testing in progress

# Day 5: Enable in production
- name: copy_salesforce_de_prd
  schedules:
    - active: true  # 🚩 Ready for production
```

## 📊 Git History Management

### Linear History

Trunk-based development with squash merges maintains a **linear git history**:

```
* Commit 5: [SNFL-9012] Fix BigQuery cursor for high cardinality
* Commit 4: [SNFL-5678] Add Emarsys Poland connector
* Commit 3: [SNFL-3456] Update Snowflake credentials rotation
* Commit 2: [SNFL-1234] Add Adobe Analytics GCS integration
* Commit 1: Initial commit
```

Benefits:

- Easy to understand timeline of changes
- Simple rollback (revert single commit)
- Clear release boundaries (by git tag)

### Commit Messages

**Format**: Each squashed commit represents one feature:
```
[SNFL-1234] Short description of feature

Detailed description of what changed and why.
Includes business justification and testing notes.
```

**Required Elements**:

- Jira ticket number in brackets
- Capitalized short description
- Detailed body explaining the change

### Git Tags for Releases

Each production deployment is tagged:
```
v1.5.0 - Add BigQuery Emarsys Poland connector
v1.4.2 - Fix Salesforce authentication
v1.4.1 - Update Adobe Analytics schema
```

Tags mark production release points and enable easy rollback to previous versions.

## 🚦 Branch Protection Rules

**Main Branch Policies**:

- **Require Pull Request**: Direct commits forbidden
- **Require Reviewers**: At least 1 approval
- **Require CI Checks**: All automated checks must pass
- **No Force Push**: History is immutable
- **Squash Merge Only**: Enforces linear history

**Feature Branch Policies**:

- Must follow naming convention: `SNFL-[0-9]{4}-?`
- Automatically deleted after merge
- No protection (developers can force push during development)

## 🎯 Best Practices

### Do's

**Merge Frequently**: Aim to merge at least once per day, multiple times if possible.

**Keep PRs Small**: Smaller PRs are easier to review, test, and merge. Target < 400 lines of code.

**Use Feature Flags**: For any feature that might need gradual rollout or quick disable.

**Test in QA First**: Always verify QA deployment before enabling in production.

**Write Clear Commit Messages**: Future you (and teammates) will thank you.

**Delete Branches Immediately**: After merge, delete the feature branch to avoid confusion.

### Don'ts

**Don't Keep Branches Open Long**: Feature branches > 3 days old are technical debt.

**Don't Bypass CI Checks**: If checks fail, fix the issue - don't override.

**Don't Merge Incomplete Features**: Use feature flags to hide work-in-progress.

**Don't Revert Unless Critical**: Fix forward when possible.

**Don't Work on Main**: Always use a feature branch, even for tiny changes.

## 📚 Related Documentation

- [Pull Request Checks](pr_checks.md) - Automated PR validation
- [Continuous Integration](ci.md) - QA deployment pipeline
- [Continuous Delivery](cd.md) - Production release process
- [YAML Style Guide](../style_guides/yaml.md) - Prefect configuration standards

## 🆘 Troubleshooting

### "My feature branch has merge conflicts"

**Solution**: Rebase onto latest `main`
```sh
git fetch origin
git rebase origin/main
# Resolve conflicts
git rebase --continue
```

### "CI checks are failing on my PR"

**Solution**: Review check outputs in Azure Pipelines

- YAML syntax errors: Fix indentation, validate with yamllint
- Python linting: Run `ruff check --fix` locally
- Integration tests: Check Prefect logs, verify credentials
- Deployment naming: Ensure names end with `_qa`, `_prd`, or `test_` prefix

### "Another feature broke my code"

**Solution**: This is a feature of trunk-based development, not a bug

- Coordinate with the other developer
- Fix integration issue with a new PR
- Consider if feature flags could isolate the conflict

### "I need to roll back a production release"

**Solution** (in order of preference):

1. Disable via feature flag (schedule `active: false`)
2. Deploy previous git tag via CD pipeline
3. Create hotfix PR with revert
4. Manual Prefect deployment disable (emergency only)
