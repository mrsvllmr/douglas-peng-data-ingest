# DGL Anonymization Solution

This document describes the Snowflake data anonymization solution built with Prefect 
to anonymize the data of cancelled customers in Snowflake for GDPR compliance.

## Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
  - [Processing Overview](#processing-overview)
  - [Core Components](#core-components)
- [How It Works](#how-it-works)
  - [1. Configuration Setup](#1-configuration-setup)
    - [Table-Level Configuration](#table-level-configuration)
    - [Column-Level Configuration](#column-level-configuration)
    - [Anonymization Rule Types](#anonymization-rule-types)
    - [SQL Generation Process](#sql-generation-process)
  - [2. Cancellation Snapshot](#2-cancellation-snapshot)
  - [3. Anonymization Process](#3-anonymization-process)
  - [4. Transaction Management](#4-transaction-management)
  - [5. Custom Queries](#5-custom-queries)
- [Environment Configuration](#environment-configuration)
  - [Environment-Specific Settings](#environment-specific-settings)
  - [Required Configuration](#required-configuration)
- [Prefect Workflow](#prefect-workflow)
  - [Flow Execution Steps](#flow-execution-steps)
  - [Error Handling](#error-handling)
- [Usage](#usage)
  - [Running the Flow](#running-the-flow)
  - [Development Setup](#development-setup)
  - [Monitoring](#monitoring)
- [Database Schema Requirements](#database-schema-requirements)
  - [Cancellation Fields](#cancellation-fields)
  - [Log Table Schema](#log-table-schema)
- [Security Considerations](#security-considerations)
- [Performance Considerations](#performance-considerations)
- [Troubleshooting](#troubleshooting)
  - [Common Issues](#common-issues)
  - [Debugging Tips](#debugging-tips)
- [Contributing](#contributing)
- [File Structure](#file-structure)

## Overview

The DGL (Douglas GDPR Anonymization) solution is a comprehensive data anonymization 
system that processes customer cancellation requests to anonymize personally 
identifiable information (PII) across multiple data warehouse tables. The system 
integrates with dbt for schema discovery and Prefect for workflow orchestration.

## Architecture

### Processing Overview

```
                    INPUTS
┌─────────────────┐    ┌─────────────────┐
│ dbt Model Schema│    │ Cancellation    │
│  (YAML configs) │    │ Requests Table  │
└─────────┬───────┘    └─────────┬───────┘
          │                      │
          └──────────┬───────────┘
                     │
                     v
          ┌─────────────────────┐
          │   Prefect Flow      │
          │   (Orchestrator)    │
          └─────────┬───────────┘
                    │
                    v
┌─────────────────────────────────────────────────────────────────┐
│                DGL Anonymization Engine                         │
├─────────────────┬─────────────────┬─────────────────────────────┤
│ DglAnonParser   │ DglQueryBuilder │ DglAnonymizer               │
│ (Schema Parse)  │ (SQL Generate)  │ (Sequential Execution)      │
└─────────────────┴─────────────────┴─────────────────────────────┘
                    │
                    v
              ┌─────────────┐
              │   Task 1:   │
              │   Table A   │
              └─────────────┘
                    │
                    v
              ┌─────────────┐
              │   Task 2:   │
              │   Table B   │
              └─────────────┘
                    │
                    v
              ┌─────────────┐
              │   Task N:   │
              │   Table N   │
              └─────────────┘
                    │
                    v
                 OUTPUTS
┌─────────────────┐    ┌─────────────────┐
│ Anonymization   │    │ Source Tables   │
│ Log             │    │ (Updated)       │
└─────────────────┘    └─────────────────┘
```

### Core Components

1. **DglAnonParser**: Parses dbt manifest.json to identify tables requiring anonymization
2. **DglQueryBuilder**: Generates SQL queries for anonymization operations
3. **DglAnonymizer**: Orchestrates the anonymization process
4. **DglAnonConfig**: Configuration management for different environments
5. **DglAnonTask**: Data structure representing a single anonymization task

## How It Works

### 1. Configuration Setup

The system identifies tables for anonymization by scanning dbt models and sources that have `dgl_anon` metadata:

#### Table-Level Configuration

```yaml
# In dbt model/source YAML
models:
  - name: customer_data
    meta:
      dgl_anon:
        # Required: How to join with cancellation data
        cancellation_join_keys:
          customer_id: unified_customer_id
          country: country_cd
        # Required: Primary keys for UPDATE operations
        source_table_primary_keys:
          id: customer_id
        # Optional: skip anonymization
        skip: false
        # Optional: custom queries (for complex datasets)
        query_anonymize: "CUSTOM_QUERY_NAME"
        query_update: "CUSTOM_UPDATE_QUERY_NAME"
```

#### Column-Level Configuration

Columns that need anonymization must have `dgl_anon` metadata with a `rule` field:

```yaml
models:
  - name: customer_data
    columns:
      # Standard text anonymization
      - name: first_name
        meta:
          dgl_anon:
            rule: "'anonymized'"
      
      # Email anonymization with customer ID pattern
      - name: email_address
        meta:
          dgl_anon:
            rule: "unified_customer_id || '@anon.douglas.' || lower(country_cd)"
      
      # Pattern-based masking for phone numbers
      - name: phone_number
        meta:
          dgl_anon:
            rule: "regexp_replace(regexp_replace(phone_number, '[0-9]', '9'), '[a-zA-Z]', 'x')"
```

#### Anonymization Rule Types
Please, keep in mind that all these rules are defined entirely and purely in
SQL, therefore you should be able to implement most anonymization rules in a 
very straightforward way!

##### 1. Static Replacement
```yaml
rule: "'anonymized'"
```
Replaces the field value with a static string. Used for names, addresses, and other text fields.

**Example**: `John Smith` → `anonymized`

##### 2. Pattern-Based Masking
```yaml
rule: "regexp_replace(regexp_replace(field_name, '[0-9]', '9'), '[a-zA-Z]', 'x')"
```
Preserves data format while masking content. Numbers become `9`, letters become `x`.

**Example**: `ABC123DEF` → `xxx999xxx`

##### 3. Email Anonymization
```yaml
rule: "unified_customer_id || '@anon.douglas.' || lower(country_cd)"
```
Creates consistent anonymized emails using customer ID and country.

**Example**: `john@example.com` → `CUST_12345@anon.douglas.de`


#### SQL Generation Process

The system collects dbt column metadata into SQL SELECT statements. Here's how it works:

##### Rule to SQL Transformation

For each column with `dgl_anon.rule`, the system generates:
```sql
{rule_expression} AS {column_name}
```

**Example transformation:**
```yaml
# dbt YAML
- name: first_name
  meta:
    dgl_anon:
      rule: "'anonymized'"
```

**Becomes SQL:**
```sql
SELECT 
    'anonymized' AS first_name,
    -- other fields...
FROM source_table
```

### 2. Cancellation Snapshot

Before processing, the system creates a snapshot of valid cancellation requests from the core cancellation table (`cdw_prd.crm.cdw_crm__dim_cancellation`):

- Filters for `cancellation_status = 'DUE'` and `cancellation_type = 'CANCEL_COMPLETE'`
- Takes the latest cancellation per customer
- Stores in environment-specific snapshot table

### 3. Anonymization Process

For each identified table, the system executes a three-step process (the task
object contains attributes with the queries qa, qu, ql):

#### Step 1: Create Anonymized Records (qa query)
```sql
-- Creates temporary table with anonymized data
CREATE TEMPORARY TABLE anon_table AS
WITH cancellation AS (...)
, source_fields AS (...)
, anonymized_records AS (
    SELECT 
        [anonymization_rules] as field_name,
        [auxiliary_fields],
        current_timestamp() as anonymization_ts
    FROM source_fields
)
SELECT * FROM anonymized_records;
```

#### Step 2: Update Source Table (qu query)
```sql
-- Updates original table with anonymized values
UPDATE source_table s
SET [anonymized_fields]
FROM anon_table a
WHERE [join_conditions];
```

#### Step 3: Log Operation (ql query)
```sql
-- Records anonymization activity
INSERT INTO log_table (...)
SELECT [...] FROM anon_table;
```

### 4. Transaction Management

Each table's anonymization is wrapped in a database transaction:
- If any step fails, the entire transaction is rolled back
- Only successful anonymizations are committed
- Failed tables are logged but don't stop processing of other tables

### 5. Custom Queries

#### Why Custom Queries?

Some datasets require custom anonymization logic due to:

1. **Complex Data Structures**: JSON/VARIANT columns with nested PII
2. **Special Business Rules**: Dataset-specific anonymization requirements
3. **Performance Optimization**: Custom logic for large or complex tables
4. **Data Format Constraints**: Maintaining specific data formats after anonymization

#### Example: ASB Card Dataset

The ASB card dataset (`CREATE_ANONYMIZED_RECORDS__DL_ASB__CARD`) requires custom logic because:

- **JSON Structure**: Contains nested JSON with customer history (we join on customer uid)
- **History Array**: Contains an array of past customers that may or may not have to be anonymized
- **Complex Join**: Because we have the customer history, we need to join on the customers within the history array, which goes beyond the usual join logic

## Environment Configuration

### Environment-Specific Settings

The system supports multiple environments through `DglAnonConfig`:

```python
# Production
cancellation_table: "maintenance_prd.anonymization.dgl_anon_cancellation"
log_table: "maintenance_prd.anonymization.dgl_anon_log"

# QA
cancellation_table: "maintenance_qa.anonymization.dgl_anon_cancellation"  
log_table: "maintenance_qa.anonymization.dgl_anon_log"

# Development
cancellation_table: "development.dbt_vpetkov.dgl_anon_cancellation"
log_table: "development.dbt_vpetkov.dgl_anon_log"
```

### Required Configuration

- `environment`: Target environment (dev, qa, prd)
- `manifest_file_path`: Path to dbt manifest.json
- `snfl_connector_block_name`: Prefect Snowflake connector block name

## Prefect Workflow

### Flow Execution Steps

```
┌─────────────────┐
│ 1. Setup        │
│ Load dbt creds  │
│ Create config   │
└─────────┬───────┘
          │
          v
┌─────────────────┐
│ 2. Preparation  │
│ dbt deps        │
│ dbt compile     │
│ → manifest.json │
└─────────┬───────┘
          │
          v
┌─────────────────┐
│ 3. Snapshot     │
│ Create cancel-  │
│ lation snapshot │
└─────────┬───────┘
          │
          v
┌─────────────────┐
│ 4. Generate     │
│ Parse manifest  │
│ Create tasks    │
└─────────┬───────┘
          │
          v
┌─────────────────┐
│ 5. Execute      │
│ Run anonymiz-   │
│ ation tasks     │
│ (sequential)    │
└─────────┬───────┘
          │
          v
┌─────────────────┐
│ 6. Report       │
│ Log success/    │
│ failure summary │
└─────────────────┘
```

1. **Setup**: Load dbt credentials and create configuration
2. **Preparation**: 
   - Install dbt packages (`dbt deps`)
   - Compile dbt manifest (`dbt compile`)
3. **Snapshot**: Create cancellation requests snapshot
4. **Generate Tasks**: Parse manifest and create anonymization tasks
5. **Execute**: Run anonymization tasks sequentially
6. **Report**: Log success/failure summary

### Error Handling

- Individual task failures are logged but don't stop the flow
- Failed tasks are collected and reported at the end
- If any tasks fail, the flow raises `AnonymizationError`
- Database transactions ensure data consistency

## Usage

### Running the Flow

```python
from dglanon.flow import dgl_anon_flow

# Run anonymization for specific environment
dgl_anon_flow(environment="qa")
```

### Development Setup

1. Create Prefect blocks for database connections (it should be named `dbt-prefect-target-config-qa`)
2. Ensure proper permissions for target schemas
3. Create log tables with appropriate access rights
4. Configure environment variables for dbt tokens

### Monitoring

The system provides comprehensive logging:
- Task-level success/failure tracking
- SQL execution details
- Performance metrics
- Error details with full stack traces

## Database Schema Requirements

### Cancellation Fields

All anonymized tables must include these fields for joining with cancellation data:

- `_cancellation_sk`: Cancellation surrogate key
- `_customer_sk`: Customer surrogate key  
- `country_cd`: Country code
- `unified_customer_id`: Unified customer identifier
- `_cancellation_version_start`: Cancellation version timestamp

### Log Table Schema

```sql
CREATE TABLE dgl_anon_log (
    _cancellation_sk STRING,
    _cancellation_version_start TIMESTAMP_LTZ,
    country_cd STRING,
    unified_customer_id STRING,
    _customer_sk STRING,
    anonymization_ts TIMESTAMP_LTZ,
    table_name STRING
);
```

## Security Considerations

- Database connections use Prefect secure blocks
- Sensitive data is processed in-memory only
- Log tables contain anonymization metadata only
- Transaction rollback prevents partial anonymization
- Environment isolation prevents cross-contamination

## Performance Considerations

- Sequential processing to maintain transaction integrity
- Temporary tables minimize memory usage
- Environment-specific data limits (PR environment: 100 records)
- Custom queries optimize complex dataset processing

## Troubleshooting

### Common Issues

1. **Missing dgl_anon metadata**: Tables won't be processed without proper metadata
2. **Join key mismatches**: Ensure cancellation join keys match table structure
3. **Permission errors**: Verify database roles have appropriate access
4. **Custom query failures**: Check custom query syntax and referenced constants

### Debugging Tips

- Enable verbose logging in Prefect
- Check dbt manifest compilation for schema issues
- Verify cancellation snapshot contains expected data
- Test custom queries independently before deployment

## Adding New Datasets for Anonymization

When adding new datasets for anonymization:

1. Add `dgl_anon` metadata to dbt model/source YAML
2. Define appropriate join keys and primary keys
3. Create custom queries if standard process isn't sufficient


## File Structure

```
prefect/dglanon/
├── __init__.py          # Package initialization
├── anonymizer.py        # Main anonymization orchestrator
├── builder.py           # SQL query generation
├── config.py            # Configuration management
├── flow.py              # Prefect workflow definition
├── parser.py            # dbt manifest parsing
├── queries.py           # SQL query templates
├── task.py              # Task data structure
└── README.md            # This documentation
```

