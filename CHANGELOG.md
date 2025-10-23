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
