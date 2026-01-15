# 📋 General Guidelines

This document provides overarching guidelines and best practices that apply to all aspects of connector development within the [:simple-git: `PENG-data-ingestion-framework`](https://dev.azure.com/dglecom/DataHub/_git/PENG-data-ingest-framework?version=GBmain). These principles **complement** the specific technical guidance found in other sections.

## 🎯 Core Principles

### Idempotency First

This is the most important principle: All connectors **must** be idempotent, meaning that re-running a pipeline with the same parameters should not result in duplicate data or corrupted state. This is achieved through:

- **Incremental loading**: Use cursor fields to track processed data (see [Extraction](extraction.md#-incremental-loading))
- **Merge write disposition**: Prefer `merge` over `append` for upsert behavior
- **State management**: Leverage `dlt`'s built-in state persistence

This is **critical** for:

- Automatic retries after failures
- Manual re-runs for troubleshooting
- Backfilling historical data
- Disaster recovery scenarios

!!! bug "Known Issue: Idempotency Implementation"

    We are aware that not all connectors currently adhere to the **idempotency principle**. Some legacy connectors may produce duplicate data when re-run or may not handle incremental loading correctly.

    We are **actively working** on fixing this across the entire connector ecosystem. When developing new connectors, please ensure proper idempotency implementation from the start.

### Environment Awareness

Connectors should behave appropriately across different environments:

- **`DEV`**: Fast iteration with limited data and relaxed schema contracts
- **`QA`**: Representative testing with moderate data volumes
- **`PROD`**: Full data processing with strict schema enforcement

### Observable by Design

Build observability into every connector (see [Monitoring](monitoring.md) for detailed guidance):

- **Comprehensive logging**: Use structured logging with appropriate log levels
- **Metrics collection**: Track volume, velocity, and quality metrics
- **Error handling**: Provide clear error messages with actionable guidance

## 🔧 Development Standards

### Code Quality

- **Type hints**: Use comprehensive type annotations
- **Documentation**: Include docstrings for all public functions and classes
- **Error handling**: Implement graceful error handling with appropriate retries
- *(🚩planned)* **Testing**: Maintain high test coverage with both unit and integration tests

!!! tip "Python Code Style Enforcement"
    We use [**:simple-ruff: Ruff**](https://docs.astral.sh/ruff/) to automatically enforce consistent **:simple-python: Python** code formatting and linting standards. Our configuration enables all available rules covering imports, formatting, naming conventions, error handling, type hints, and code quality best practices.

    See the [**Python Style Guide**](../style_guides/python.md) for detailed requirements including PEP 8 compliance, modern Python syntax usage, and CI integration. All pull requests are automatically checked, and violations will cause pipeline failures.

## ⏱️ Timestamp Handling

**All timestamps must be stored in UTC at the highest possible precision using Snowflake's `TIMESTAMP_TZ` data type.**

This requirement is critical for:

- **Debugging and troubleshooting**: Consistent timezone handling enables accurate correlation of events across different systems and time zones
- **Data consistency**: Prevents timezone-related data discrepancies and ensures reproducible results
- **Cross-system integration**: Enables reliable data joins and comparisons across different source systems

**Implementation guidelines**:

- **Use `TIMESTAMP_TZ`**: Always specify `timezone=True` (default) in column hints to ensure Snowflake uses `TIMESTAMP_TZ` instead of `TIMESTAMP_NTZ`
- **Preserve precision**: Configure `dlt` to maintain the highest precision supported by the source system (up to nanoseconds)
- **Validate timezone handling**: Test that source system timestamps match the actual results in Snowflake, especially verifying correct timezone conversion

**Key considerations from `dlt` documentation**:

- `dlt` normalizes all timestamps to UTC by default when `timezone=True` is set (or not specified)
- Snowflake supports precision from 0 (seconds) to 9 (nanoseconds) via column precision hints
- When using Parquet format, `dlt` automatically adds UTC timezone information to all timestamps
- For sources with naive timestamps, they are always treated as UTC (system timezone is ignored)

**References**:

- [Snowflake timestamp data types in `dlt`](https://dlthub.com/docs/dlt-ecosystem/destinations/snowflake#data-types)
- [`dlt` timestamp and timezone handling](https://dlthub.com/docs/general-usage/schema#handling-of-timestamp-and-time-zones)
- [Parquet timestamp behavior](https://dlthub.com/docs/dlt-ecosystem/file-formats/parquet#timestamps-and-timezones)

## 💡 Quick Reference

### Common Patterns

- **Configuration validation**: Validate early, fail fast
- **Incremental processing**: Always prefer incremental over full loads
- **Error recovery**: Implement appropriate retry logic
- **State management**: Use `dlt`'s state management features
- **Resource cleanup**: Always clean up resources in test modes

### Anti-Patterns to Avoid

- **Hardcoded values**: Never hardcode environment-specific values
- **Silent failures**: Always log errors and provide meaningful messages
- **Resource leaks**: Always clean up connections and temporary files
- **Blocking operations**: Use async patterns for I/O-bound operations
- **Monolithic functions**: Keep functions small and focused

---

**Remember**: These guidelines are living documents that evolve with our understanding and requirements. When you identify improvements or new patterns, update this documentation and share knowledge with the team.
