## 0.4.0b11 (2025-10-30)

### Fix

- **devops**: 🐛 fix process to set build number from version in deployment pipeline

## 0.4.0b10 (2025-10-29)

### Fix

- **devops**: 🐛 fix process to set build number from version

## 0.4.0b9 (2025-10-29)

### Feat

- **devops**: ✨ update build number and add build tag in pipelines

## 0.4.0b8 (2025-10-29)

### Refactor

- **devops**: 🔧 refactor Dockerfile to to use multi stage build and reduce image size

## 0.4.0b7 (2025-10-28)

### Fix

- **devops**: 🐛 correct command to retrieve second most recent Git tag

## 0.4.0b6 (2025-10-28)

### Fix

- **devops**: 🐛 fix git diff for identifying connector changes for branches with multiple commits

## 0.4.0b5 (2025-10-28)

### Fix

- **devops**:  🐛 fix dependencies for prepare_prefect_testing job

## 0.4.0b4 (2025-10-28)

### Feat

- **bigquery_emarsys**: ✨ add production environment check for sample size

## 0.4.0b3 (2025-10-28)

### Fix

- **bigquery_emarsys**: 🐛 update table_backend to use sqlalchemy for table automation_node_executions

### Perf

- **bigquery_emarsys**: ⚡️ adjust buffer and file size limits for writing intermediate parquet files

## 0.4.0b2 (2025-10-24)

### Fix

- **devops**: 🐛 update connector change detection to use HEAD~2

## 0.4.0b1 (2025-10-24)

### Feat

- **adobe_analytics_dlt**: ✨ re-enable qa deployment with limited data processing

## 0.4.0b0 (2025-10-23)

### Feat

- **connectors**: ✨ implement Python based Prefect deployment versioning

### Fix

- **funnel**: 🐛 update script execution for environment setup
- **devops**: 🐛 update display name for branch checkout in CI pipeline
- **devops**: 🐛 correct parameter reference for version bump script

### Refactor

- **devops**: 🔧 update changelog setting to false on version bump, create changelog only during production deployment
- **devops**: 🔧 update CI pipeline to tag and push beta releases and use as deployment version

## 0.3.0 (2025-10-23)

### Feat

- **devops**: ✨ update Docker image configuration to use GCP registry

### Fix

- **devops**: 🐛 correct syntax error in NSG rule name generation

## 0.2.0 (2025-10-22)

### Feat

- **devops**: ✨ add parameter for annotated tag message in CI pipeline

### Fix

- **devops**: 🐛 update NSG rule name and description for Azure VM

### Perf

- **devops**: ✨ set max parallel jobs to 6 in pipeline stages

## 0.1.1 (2025-10-22)

### Fix

- **devops**: 🐛 update git push command to include tags
- **devops**: 🐛 correct git tag handling in Azure Pipeline for connectors

## 0.1.0 (2025-10-22)

### Feat

- **devops**: ✨ update deployment pipeline to use Commitizen for versioning
- **devops**: ✨ add commit message check for Conventional Commits compliance

### Refactor

- **connectors**: 🔧 update deployment naming convention to require _prod suffix
- **devops**: 🔧 aligning deployment name validation for Prefect connectors
