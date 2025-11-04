# 📚 Principles

This section outlines the principles and best practices for developing new data ingestion connectors within the [:simple-git: `PENG-data-ingestion-framework`](https://dev.azure.com/dglecom/DataHub/_git/PENG-data-ingest-framework?version=GBmain). Adhering to these guidelines will ensure that our connectors are consistent, reliable, maintainable, and follow industry best practices for data engineering.

## 🎯 Overview

Our data ingestion framework is built on two core technologies:

- **`dlt`** (data load tool): An open-source Python library for building scalable, maintainable data pipelines
- **:simple-prefect: Prefect**: A modern workflow orchestration platform for coordinating and monitoring pipeline execution

These guidelines are designed to help data engineers across our organization build connectors that:

<div class="annotate" markdown>
- ✅ Are **idempotent** (1) and safe to re-run
- ✅ Follow [**consistent patterns**](connector_structure.md) and structures
- ✅ Are [**observable**](monitoring.md) and easy to troubleshoot
- ✅ Handle [**errors gracefully**](data_ingestion.md#error-handling-and-resilience) with appropriate retries
- ✅ Are [**well-tested**](testing.md) with automated integration tests
- ✅ Support **multiple environments** (`DEV`, `QA`, `PROD`)
- ✅ Are **maintainable** by any team member
</div>

1.   **Idempotency** means a pipeline can be run multiple times with the same input without causing unintended side effects. Re-running an idempotent pipeline with the same parameters produces the same result as running it once. This is crucial for reliable data pipelines that may need to be retried due to transient failures.

## 🔧 What is `dlt`?

!!! info "Learn `dlt` Before You Start"
    This documentation provides guidance specific to our framework's implementation patterns and best practices. However, it does **not** explain the **`dlt`** framework itself in detail. Before building connectors, you must familiarize yourself with **`dlt`** by thoroughly reading the [**official `dlt` documentation**](https://dlthub.com/docs/intro).

    Understanding **`dlt`**'s core concepts, APIs, and patterns is essential for successful connector development.

**`dlt`** is an open-source Python library that simplifies the process of loading data from various, often complex and unstructured, sources into well-structured, query-ready datasets. It is designed to be lightweight, easy to use, and scalable, making it an ideal choice for our data ingestion framework.

We have chosen **`dlt`** as a core component of our data ingestion framework for several key reasons:

- **Versatile Source Support**: **`dlt`** extracts data from [REST APIs](https://dlthub.com/docs/tutorial/rest-api), [SQL databases](https://dlthub.com/docs/tutorial/sql-database), [cloud storage](https://dlthub.com/docs/tutorial/filesystem), [Python data structures](https://dlthub.com/docs/tutorial/load-data-from-an-api), [and many more](https://dlthub.com/docs/dlt-ecosystem/verified-sources).
- **Automatic Schema Management**: **`dlt`** infers [schemas](https://dlthub.com/docs/general-usage/schema) and [data types](https://dlthub.com/docs/general-usage/schema#data-types), [normalizes the data](https://dlthub.com/docs/general-usage/schema#data-normalizer), and handles nested data structures automatically.
- **Popular Destinations**: **`dlt`** supports a variety of [popular destinations](https://dlthub.com/docs/dlt-ecosystem/destinations) including **:simple-snowflake: Snowflake** and has an interface to add custom destinations to create reverse ETL pipelines.
- **Pipeline Automation**: **`dlt`** automates pipeline maintenance with [incremental loading](https://dlthub.com/docs/general-usage/incremental-loading), [schema evolution](https://dlthub.com/docs/general-usage/schema-evolution), and [schema and data contracts](https://dlthub.com/docs/general-usage/schema-contracts).
- **Data Access and Transformation**: **`dlt`** supports [Python and SQL data access](https://dlthub.com/docs/general-usage/dataset-access), [transformations](https://dlthub.com/docs/dlt-ecosystem/transformations) and supports [pipeline inspection](https://dlthub.com/docs/general-usage/dashboard).

## ⚙️ How does **`dlt`** work?

**`dlt`** operates in three distinct phases: **Extract**, **Normalize**, and **Load**. Understanding these phases is crucial for building effective connectors.

### Extract

Extract can be run individually with the `extract` command on the pipeline:

```python
pipeline.extract(data)
```

During the extract phase, **`dlt`** fully extracts the data from your [sources](https://dlthub.com/docs/dlt-ecosystem/verified-sources) to your hard drive into a new [load package](https://dlthub.com/docs/general-usage/destination-tables#load-packages-and-load-ids), which will be assigned a unique ID and will contain your raw data as received from your sources.

**Key capabilities**:

- [Supply schema hints](https://dlthub.com/docs/general-usage/resource#define-schema) to define data types, primary keys, and indexes
- [Limit](https://dlthub.com/docs/general-usage/resource#sample-from-large-data) the number of items extracted in one run
- Use [incremental cursor fields](https://dlthub.com/docs/general-usage/incremental-loading#incremental-loading-with-cursors) to track processed data
- Tune performance with [parallelization](https://dlthub.com/docs/reference/performance#extract)
- Apply filters to [obfuscate](https://dlthub.com/docs/general-usage/customising-pipelines/pseudonymizing_columns) or [remove](https://dlthub.com/docs/general-usage/customising-pipelines/removing_columns) personal data
- Use [transformers](https://dlthub.com/docs/examples/transformers) to create derivative data

### Normalize

Normalize can be run individually with the `normalize` command on the pipeline. Normalize is dependent on having a completed extract phase and will not do anything if there is no extracted data.

```python
pipeline.normalize()
```

During the normalization phase, **`dlt`** inspects and normalizes your data and computes a [schema](https://dlthub.com/docs/general-usage/schema) corresponding to the input data. The schema will automatically evolve to accommodate any future source data changes like new columns or tables. **`dlt`** will also unnest nested data structures into child tables and create variant columns if detected values do not match a schema computed during a previous run.

**Key capabilities**:

- Automatic schema inference and evolution
- [Define allowed nesting level](https://dlthub.com/docs/general-usage/source#reduce-the-nesting-level-of-generated-tables) of input data
- [Apply schema contracts](https://dlthub.com/docs/general-usage/schema-contracts) to govern schema evolution
- Control how non-conforming rows are treated$$
- [Performance tuning](https://dlthub.com/docs/reference/performance#normalize) for large datasets

The result is an updated load package with normalized data in a format your destination understands and a full schema for migration.

### Load

Load can be run individually with the `load` command on the pipeline. Load is dependent on having a completed normalize phase and will not do anything if there is no normalized data.

```python
pipeline.load()
```

During the loading phase, **`dlt`** first runs schema migrations as needed on your destination and then loads your data into the destination. **`dlt`** will load your data in smaller chunks called load jobs to be able to parallelize large loads. If the connection to the destination fails, it is safe to rerun the pipeline, and **`dlt`** will continue to load all load jobs from the current load package.

**Key capabilities**:

- Automatic schema migration
- Parallelized loading with load jobs
- Different [write_dispositions](https://dlthub.com/docs/general-usage/incremental-loading#choosing-a-write-disposition) (replace, append, merge)
- State persistence in special tables
- Incremental state restoration across machines

**`dlt`** also creates special tables that store the internal **`dlt`** schema, information about all load packages, and state information which is used by incrementals to restore state from previous runs.

## 🎭 Why **Prefect**?

**:simple-prefect: Prefect** is our orchestration platform of choice. It's an open-source orchestration engine that turns your Python functions into production-grade data pipelines with minimal friction. You can build and schedule workflows in pure Python—no DSLs or complex config files—and run them anywhere you can run Python.

**:simple-prefect: Prefect** provides essential features that make it ideal for orchestrating our **`dlt`** pipelines:

- **Pythonic & Developer-Friendly**: Write workflows in native Python—no DSLs, YAML, or special syntax. Full support for type hints, async/await, and modern Python patterns. Use your existing IDE, debugger, and testing tools just like any other Python code.

- **Robust State & Recovery**: Track success, failure, and retry states automatically. Resume interrupted runs from the last successful point, and cache expensive computations to avoid unnecessary rework—critical for long-running data pipelines.

- **Modern Observability**: Real-time flow run monitoring, logging, and state tracking through an intuitive UI. View dependency graphs and DAGs automatically—just run your flow and open the UI. Perfect for troubleshooting pipeline issues.

- **Flexible Deployment**: Start flows locally for easy development, then deploy them anywhere—from a single process to containers, **:simple-kubernetes: Kubernetes**, or cloud services—without vendor lock-in. Infrastructure is defined by code (not just configuration).

These capabilities combine to provide production-ready orchestration for our data ingestion framework, ensuring reliable, observable, and maintainable pipelines.

## 💬 Getting Help

If you have questions or need assistance:

1. Review the existing connectors:
   - [`adobe_analytics_dlt`](https://dev.azure.com/dglecom/DataHub/_git/PENG-data-ingest-framework?version=GBmain&path=/prefect/connectors/adobe_analytics_dlt)
   - [`message_broker_dlt`](https://dev.azure.com/dglecom/DataHub/_git/PENG-data-ingest-framework?version=GBmain&path=/prefect/connectors/message_broker_dlt)
   - [`bigquery_emarsys`](https://dev.azure.com/dglecom/DataHub/_git/PENG-data-ingest-framework?version=GBmain&path=/prefect/connectors/bigquery_emarsys)
2. Check the [**`dlt`** documentation](https://dlthub.com/docs)
3. Check the [**:simple-prefect: Prefect** documentation](https://docs.prefect.io)
4. Reach out to the Platform Engineering (PENG) team

## 🤝 Contributing

All connectors should follow these principles. When you identify improvements or patterns that should be standardized, please:

1. Update the relevant principle documentation
2. Create examples in existing connectors
3. Share knowledge with the team
