# :simple-yaml: YAML Style Guide

When structuring **:simple-yaml: YAML configuration files** for **:simple-prefect: Prefect** deployments in our Data Ingest repository, it is essential to maintain consistency, readability, and adherence to the **DRY (Don't Repeat Yourself)** principle to ensure efficient orchestration of **dlt-powered** data pipelines.

Well-structured deployment configurations reduce errors, simplify maintenance, and enable platform engineers to quickly understand and modify ingestion workflows.

---

## 📁 File Organization & Structure

### Prefect Deployment Files

**✅ One file per connector**: Each data source connector has its own `prefect.yaml` file that defines all related deployments:

```
prefect/connectors/
├── bigquery_emarsys/
│   ├── prefect.yaml          # ✅ All Emarsys deployments
│   ├── main.py
│   └── Dockerfile
├── salesforce/
│   ├── prefect.yaml          # ✅ All Salesforce deployments
│   ├── main.py
│   └── Dockerfile
└── postgresql/
    ├── prefect.yaml          # ✅ All PostgreSQL deployments
    ├── main.py
    └── Dockerfile
```

**❌ Avoid splitting deployments**: Don't create separate YAML files for each environment or country - use YAML anchors and references instead.

### Required Top-Level Sections

**✅ Consistent top-level order**: Every `prefect.yaml` must follow this structure:

```yaml
# 1. File header with connector description
#################################
#                               #
#      BigQuery Emarsys         #
#      (powered by dlt)         #
#                               #
#################################

# 2. Project metadata
name: <Project Name>
prefect-version: 3.6.27

# 3. Build steps
build:
  - prefect.deployments.steps.run_shell_script:
      # build configuration

# 4. Push steps
push:
  - prefect_docker.deployments.steps.push_docker_image:
      # push configuration

# 5. Pull steps
pull:
  - prefect.deployments.steps.set_working_directory:
      # pull configuration

# 6. Definitions (anchors and reusable configs)
definitions:
  work_pools: {...}
  concurrency_limits: {...}
  configuration: {...}
  parameters: {...}
  schedules: {...}

# 7. Deployments
deployments:
  - name: <deployment_name>
    # deployment configuration
```

---

## ⚓ DRY Principle with Definitions

### Work Pool Anchors

**✅ Define reusable work pools**: Use YAML anchors to avoid repeating work pool configurations:

```yaml
definitions:
  work_pools:
    base_pool: &base_pool
      name: standard
      job_variables:
        image: "{{ build_image.image_name }}:{{ build_image.tag }}"
        volume: "{{ get-dlt-dir.stdout }}"

    production_work_pool: &production_work_pool
      <<: *base_pool
      name: docker
      work_queue_name: emarsys-prod

    qa_work_pool: &qa_work_pool
      <<: *base_pool
      work_queue_name: emarsys-qa

    integration_test_work_pool: &integration_test_work_pool
      <<: *base_pool
      work_queue_name: fastlane
```

**Key Patterns**:

- `base_pool` defines common configuration for all environments
- Environment-specific pools extend the base with `<<: *base_pool`
- Work queue names clearly identify the environment and purpose

### Concurrency Control

**✅ Centralize concurrency limits**:

```yaml
definitions:
  concurrency_limits:
    cancel_concurrent_runs: &cancel_concurrent_runs
      limit: 1
      collision_strategy: "CANCEL_NEW"
```

This prevents multiple instances of the same deployment from running simultaneously and ensures data consistency.

### Configuration Inheritance

**✅ Layer configuration with inheritance**:

```yaml
definitions:
  configuration:
    base_config: &base_config
      version: "{{ get-execution-env.stdout }}"
      concurrency_limit: *cancel_concurrent_runs
      tags:
        - "{{ $EXECUTION_ENV }}"

    standard_config: &standard_config
      <<: *base_config
      # Additional standard deployment settings
```

### Parameter Defaults

**✅ Define environment-specific defaults**:

```yaml
definitions:
  parameters:
    bigquery_table_defaults_qa: &bigquery_table_defaults_qa
      initial_value: "2025-08-01T00:00:00Z"
      write_disposition: append
      cursor_field: loaded_at

    bigquery_table_defaults_prod: &bigquery_table_defaults_prod
      initial_value: "2024-01-01T00:00:00Z"
      write_disposition: append
      cursor_field: loaded_at
```

**Why This Matters**: Different environments often have different data requirements (`QA` needs recent data, `PROD` needs full history). Centralizing these defaults makes updates easy and consistent.

### Schedule Definitions

**✅ Define reusable schedule patterns**:

```yaml
definitions:
  schedules:
    bigquery_emarsys_qa_schedules: &bigquery_emarsys_qa_schedules
      - cron: "0 15 * * 0"           # Sundays at 3 PM
        timezone: "Europe/Berlin"
        active: false                # QA schedules typically disabled

    bigquery_emarsys_prod_schedules: &bigquery_emarsys_prod_schedules
      - cron: "45 0 * * *"           # Daily at 12:45 AM
        timezone: "Europe/Berlin"
        active: true
```

---

## 🏷️ Deployment Naming & Organization

### Naming Conventions

**✅ Follow strict naming patterns**:

```yaml
# Pattern: <action>_<source>_<country>_<connector>_<environment>
copy_bigquery_de_emarsys_prd       # ✅ Production deployment for Germany
copy_bigquery_at_emarsys_qa        # ✅ QA deployment for Austria
test_bigquery_emarsys              # ✅ Integration test deployment

# Invalid patterns:
bigquery_emarsys_de_prod           # ❌ Missing action verb
emarsys_de_prd                     # ❌ Missing source system
copy_emarsys_production_de         # ❌ Wrong order and format
```

**Required Suffixes**:

- Production: `_prd` or `_prod`
- QA: `_qa`
- Integration Tests: `test_` prefix

!!! danger "Validation Enforced"
    Deployment names **must** match these patterns or they will fail validation checks in the CI pipeline.

### Grouping by Environment

**✅ Organize deployments with visual headers**:

```yaml
deployments:
  #########################################
  #                                       #
  #      PRODUCTION Deployments           #
  #                                       #
  #########################################

  - name: copy_bigquery_de_emarsys_prd
    # ... deployment config

  - name: copy_bigquery_at_emarsys_prd
    # ... deployment config

  #########################################
  #                                       #
  #   QUALITY ASSURANCE Deployments       #
  #                                       #
  #########################################

  - name: copy_bigquery_de_emarsys_qa
    # ... deployment config

  #########################################
  #                                       #
  #   INTEGRATION TEST Deployments        #
  #                                       #
  #########################################

  - name: test_bigquery_emarsys
    # ... deployment config
```

### Deployment Configuration

**✅ Use inheritance for common properties**:

```yaml
- name: copy_bigquery_de_emarsys_prd
  <<: *standard_config                # Inherit base configuration
  work_pool: *production_work_pool    # Reference production work pool
  description: 🇩🇪 Germany (PRD) | Copy Emarsys tables from Google BigQuery into Snowflake
  entrypoint: prefect/connectors/bigquery_emarsys/main.py:copy_bigquery_emarsys_to_snowflake
  parameters:
    config:
      pipeline_name: bigquery_emarsys_de
      dataset_name: bigquery_emarsys_de
      env: PROD
      bigquery_config:
        project_id: sap-od-emadglprodde
        tables:
          - <<: *bigquery_table_defaults_prod
            table_name: email_campaigns
          - <<: *bigquery_table_defaults_prod
            table_name: email_opens
      bigquery_source_block: bigquery-emarsys-de-connector-prd
      snowflake_config:
        snowflake_destination_block: snowflake-emarsys-de-connector-prd
  schedules: *bigquery_emarsys_prod_schedules
```

---

## 📊 Table Configuration Patterns

### Using Default Values

**✅ Inherit defaults and override only differences**:

```yaml
tables:
  # Standard table inheriting all defaults
  - <<: *bigquery_table_defaults_prod
    table_name: email_campaigns

  # Override write_disposition
  - <<: *bigquery_table_defaults_prod
    table_name: automation_programs
    cursor_field: null
    write_disposition: replace

  # Override multiple properties
  - <<: *bigquery_table_defaults_prod
    table_name: contact_list_mapping
    use_time_window: true
    time_window_size_days: 5
    cursor_field: contact_list_execution_date
    initial_value: "2025-04-01T00:00:00Z"
    is_high_cardinality_cursor: true
```

### Common Override Patterns

```yaml
# Full replace instead of incremental
- <<: *bigquery_table_defaults_prod
  table_name: automation_programs
  write_disposition: replace
  cursor_field: null

# High cardinality cursor optimization
- <<: *bigquery_table_defaults_prod
  table_name: revenue_attribution
  cursor_field: partitiontime
  is_high_cardinality_cursor: true

# Alternative backend for problematic tables
- <<: *bigquery_table_defaults_prod
  table_name: inbox_campaigns
  table_backend: sqlalchemy

# Time window for large incremental loads
- <<: *bigquery_table_defaults_prod
  table_name: client_snapshots
  use_time_window: true
  time_window_size_days: 10
  is_high_cardinality_cursor: true
```

---

## 🔧 Build, Push & Pull Steps

### Build Configuration

**✅ Standard build pattern for dlt connectors**:

```yaml
build:
  # Get execution environment (prod/qa/dev)
  - prefect.deployments.steps.run_shell_script:
      id: get-execution-env
      script: |
        chmod +x ./prefect/get_env.sh\n
        ./prefect/get_env.sh\n
      stream_output: true
      expand_env_vars: true

  # Get dlt directory path
  - prefect.deployments.steps.run_shell_script:
      id: get-dlt-dir
      script: |
        python prefect/get_dlt_dir.py
      stream_output: true
      expand_env_vars: true

  # Build Docker image
  - prefect_docker.deployments.steps.build_docker_image:
      id: build_image
      requires: prefect-docker==0.7.1
      image_name: europe-west4-docker.pkg.dev/prj-dgl-c-assets/containers/datahub-peng-dif-bigquery-emarsys-dlt
      tag: "{{ get-execution-env.stdout }}"
      dockerfile: prefect/connectors/bigquery_emarsys/Dockerfile
      platform: linux/amd64
      buildargs:
        DEPENDENCY_GROUP: bigquery_emarsys
        CONNECTOR_NAME: bigquery_emarsys
```

**Key Elements**:

- `id` values are referenced in later steps with `{{ step_id.stdout }}`
- `stream_output: true` shows script output in Prefect logs
- `buildargs` customize the Docker image per connector

### Push Configuration

**✅ Push to Azure Container Registry**:

```yaml
push:
  - prefect_docker.deployments.steps.push_docker_image:
      requires: prefect-docker==0.7.1
      image_name: "{{ build_image.image_name }}"
      tag: "{{ build_image.tag }}"
      credentials: "{{ prefect.blocks.docker-registry-credentials.google-artifact-registry }}"
```

### Pull Configuration

**✅ Set working directory in container**:

```yaml
pull:
  - prefect.deployments.steps.set_working_directory:
      directory: /opt/prefect/bigquery_emarsys/
```

---

## 🛡️ Schema Contracts

### Consistent Schema Evolution

**✅ Define schema contract behavior** for all deployments:

```yaml
parameters:
  config:
    schema_contract:
      tables: evolve       # Allow new tables
      columns: freeze      # Prevent column changes
      data_type: freeze    # Prevent data type changes
```

**Why This Matters**: Schema contracts protect downstream consumers from breaking changes while allowing controlled evolution.

---

## 💬 Comments & Documentation

### Section Headers

**✅ Use clear visual section headers**:

```yaml
#################################
#                               #
#      BigQuery Emarsys         #
#      (powered by dlt)         #
#                               #
#################################
```

### Validation Notes

**✅ Highlight validation rules**:

```yaml
deployments:
  # ! Deployments have to be named with suffix _qa, _prd, or _prod or
  # ! prefixed with test_ to pass validation!

  - name: copy_bigquery_de_emarsys_prd
    # ... config
```

### Inline Explanations

**✅ Document non-obvious configurations**:

```yaml
tables:
  # Contact list mapping requires time windows due to BigQuery partition limits
  - <<: *bigquery_table_defaults_prod
    table_name: contact_list_mapping
    use_time_window: true
    time_window_size_days: 5
```

---

## 📐 Formatting Standards

### Indentation Rules

**✅ Use 2 spaces consistently**:

```yaml
deployments:
  - name: copy_bigquery_de_emarsys_prd
    <<: *standard_config
    work_pool: *production_work_pool
    parameters:
      config:
        pipeline_name: bigquery_emarsys_de
        tables:
          - <<: *bigquery_table_defaults_prod
            table_name: email_campaigns
```

### Blank Line Usage

**✅ Separate deployments and logical sections**:

```yaml
- name: copy_bigquery_de_emarsys_prd
  # ... configuration

- name: copy_bigquery_at_emarsys_prd
  # ... configuration
```

### YAML Syntax Best Practices

```yaml
# Multiline strings with pipe operator
description: |
  Copy Emarsys tables from Google BigQuery into Snowflake.
  Supports incremental loading with cursor fields.

# Inline references to build step outputs
image: "{{ build_image.image_name }}:{{ build_image.tag }}"

# Prefect block references
credentials: "{{ prefect.blocks.docker-registry-credentials.google-artifact-registry }}"

# Environment variable expansion
tags:
  - "{{ $EXECUTION_ENV }}"
```

---

## ⚠️ Common Pitfalls

### Missing Anchor Usage

**❌ Repeating configuration**:

```yaml
# Bad - repetitive
- name: copy_bigquery_de_emarsys_prd
  version: "{{ get-execution-env.stdout }}"
  concurrency_limit:
    limit: 1
    collision_strategy: "CANCEL_NEW"
  tags:
    - "{{ $EXECUTION_ENV }}"

- name: copy_bigquery_at_emarsys_prd
  version: "{{ get-execution-env.stdout }}"
  concurrency_limit:
    limit: 1
    collision_strategy: "CANCEL_NEW"
  tags:
    - "{{ $EXECUTION_ENV }}"
```

**✅ Using DRY principle**:

```yaml
definitions:
  configuration:
    base_config: &base_config
      version: "{{ get-execution-env.stdout }}"
      concurrency_limit: *cancel_concurrent_runs
      tags:
        - "{{ $EXECUTION_ENV }}"

deployments:
  - name: copy_bigquery_de_emarsys_prd
    <<: *base_config

  - name: copy_bigquery_at_emarsys_prd
    <<: *base_config
```

### Inconsistent Naming

**❌ Mixed naming patterns**:

```yaml
deployments:
  - name: copy_bigquery_de_emarsys_prd
  - name: bigquery_at_prod              # ❌ Wrong pattern
  - name: emarsys_fr_production         # ❌ Wrong pattern
```

**✅ Consistent naming**:

```yaml
deployments:
  - name: copy_bigquery_de_emarsys_prd
  - name: copy_bigquery_at_emarsys_prd
  - name: copy_bigquery_fr_emarsys_prd
```

### Environment Value Confusion

**❌ Hardcoding environment-specific values**:

```yaml
- name: copy_bigquery_de_emarsys_qa
  parameters:
    config:
      initial_value: "2024-01-01T00:00:00Z"    # ❌ PROD value in QA deployment
```

**✅ Using environment-specific anchors**:

```yaml
- name: copy_bigquery_de_emarsys_qa
  parameters:
    config:
      tables:
        - <<: *bigquery_table_defaults_qa      # ✅ QA-specific defaults
          table_name: email_campaigns
```

---

## ✅ Validation Requirements

### YAML Syntax Validation

All `prefect.yaml` files are validated with `yamllint` in the CI pipeline. Common issues:

- Inconsistent indentation (must be 2 spaces)
- Missing quotes around special characters
- Invalid YAML syntax
- Incorrect anchor/reference usage

### Deployment Name Validation

CI checks enforce deployment naming patterns:

- Must end with `_qa`, `_prd`, or `_prod`
- OR start with `test_` for integration tests
- Failures block PR merge

### File Reference Validation

Ensure all referenced scripts and files exist:

- `./prefect/get_env.sh`
- `prefect/get_dlt_dir.py`
- Dockerfile paths
- Entrypoint Python files

---

## 📚 Related Documentation

- [Prefect Deployments Documentation](https://docs.prefect.io/latest/concepts/deployments/) - Official Prefect deployment reference
- [dlt Documentation](https://dlthub.com/docs/intro) - Data load tool framework
- [How to Create a Pull Request](../howto/pr.md) - PR workflow and guidelines

---

## 💡 Best Practices Summary

**Definitions First**: Always define reusable configurations in the `definitions` section before using them in deployments.

**Environment Separation**: Use anchors to separate environment-specific configurations (`QA` vs `PROD` schedules, initial values, etc.).

**Table Defaults**: Define table defaults once and override only when necessary.

**Naming Consistency**: Follow strict naming conventions for deployments, work pools, and anchors.

**Schema Contracts**: Always define schema contract behavior to protect downstream systems.

**Comments**: Document non-obvious configurations, especially business rules or performance optimizations.

**Validation**: Run yamllint locally before committing changes to catch syntax errors early.