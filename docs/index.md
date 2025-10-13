# Hey you! 👋

Glad you found your way to our **Data Ingest Framework** documentation. You may be wondering where exactly you ended up here… so let us explain.

On this documentation we – **the Platform Engineering Team, which is part of the Douglas DataHub** – want to inform you from now on about different topics around **:simple-prefect: Prefect-orchestrated** data ingestion powered by **dlt**, e.g.

* What is our [**Git Workflow**](./devops/git.md) and why did we choose trunk-based development?
* How do I create a [**Pull Request**](./howto/pr.md) and what checks are enforced?
* How do I [**set up my development environment**](./howto/setup.md)?
* What are our [**Python**](./style_guides/python.md) / [**dlt**](./style_guides/dlt.md) and [**YAML**](./style_guides/yaml.md) coding standards?
* What is the [**CI/CD process**](./devops/ci.md) and how do releases work?
* How is [**Prefect**](./devops/prefect.md) configured and deployed?
* What is the [**Standard Integration Pattern**](./other/sip.md) for new data sources?
* Which integrations have already been implemented in this repository?
* ...and much more.

<figure markdown>
  ![Prefect and dlt](./assets/prefect_dlt_logos.png){ width="600px" }
  <figcaption>Prefect for orchestration, dlt for data loading</figcaption>
</figure>

## 🚀 What is the Data Ingest Framework?

The Data Ingest Framework is our **centralized solution** for extracting data from various source systems and loading it into **:simple-snowflake: Snowflake** for analytics and data science use cases.

### Core Technologies

**:simple-prefect: Prefect**:

- Workflow orchestration platform
- Manages scheduling, retry logic, and monitoring
- Provides UI for deployment management and observability
- Handles credentials and secrets management via Prefect Blocks

**dlt (data load tool)**:

- Python framework for building data pipelines
- Handles schema evolution automatically
- Supports incremental loading with cursor fields
- Provides built-in data quality checks

### Architecture Overview

!!! note "Still under construction..."

    Just as the **Snowflake :simple-snowflake:** data platform is constantly evolving, this chart is also wip.

```mermaid
%% Prefect + dlt + CI/CD Architekturdiagramm
graph TD
    %% ========== CI/CD Ebene ==========
    subgraph CI["CI/CD – Azure DevOps"]
        A1["main-Branch Push"]
        A2["Build Pipeline<br>(Docker Build + pytest)"]
        A3["Push Image<br>→ Artifact Registry"]
        A4["Deploy Pipeline<br>(Helm/Kubectl Apply + Prefect Deployment)"]
        A1 --> A2 --> A3 --> A4
    end

    %% ========== Infrastruktur ==========
    subgraph GCP["Google Cloud Infrastruktur"]
        subgraph REG["Artifact Registry"]
            AR["Container Images"]
        end
        
        subgraph GKE["GKE – Kubernetes Cluster"]
            subgraph PREFECT["Prefect Cluster"]
                PS["Prefect Orion API<br>+ UI"]
                PDB["Prefect DB<br>(Postgres on Cloud SQL / PVC)"]
                PA["Prefect Agents<br>(Flow Executors)"]
                PS --> PDB
                PA --> PS
            end

            subgraph FLOW["Flow Runtime Pods"]
                F1["Prefect Flow<br>(Python + dlt)"]
                F2["dlt Pipeline<br>(extract → load)"]
                F1 --> F2
            end
        end
        
        subgraph STORAGE["Persistenter Speicher"]
            GCS["Google Cloud Storage<br>(dlt cache / staging / logs)"]
            SQL["Cloud SQL (Postgres)<br>(Prefect DB)"]
        end

        %% ========== Datenziel ==========
        subgraph SNOW["Snowflake"]
            SF["Database: stg_prd<br>Destination Tables"]
        end
        
        %% Optional: Zukünftiger Lakehouse Pfad
        subgraph FUTURE["(Optional) Future: Lakehouse"]
            DL["Data Lake (e.g. GCS + DuckDB/Parquet)"]
        end
    end

    %% Verbindungen CI/CD
    A3 -->|Push Image| AR
    A4 -->|Deploys Prefect + Flow Pods| GKE

    %% Prefect + dlt Zusammenhänge
    AR -->|Pull Image| PA
    PA -->|Runs| F1
    F2 -->|writes| SF
    F2 -->|cache + staging| GCS
    PS -->|logs + metrics| GCS

    %% Persistenz
    PS --> SQL
    PDB --> SQL

    %% Zukunftspfad
    F2 -.->|Alternative Destination| DL
```

## 🎯 Key Features

### Trunk-Based Development

We use **trunk-based development** with feature flags for rapid iteration and continuous integration:

- Single long-lived `main` branch
- Short-lived feature branches (best case < 24-72 hours)
- Feature flags for gradual production rollouts
- No complex release branch management

Learn more: [Git Workflow](./devops/git.md)

### Automated Testing & Deployment

Every code change goes through rigorous validation:

- **PR Checks**: YAML linting, Python linting (ruff), deployment naming validation
- **Integration Tests**: End-to-end connector testing with real credentials
- **QA Deployment**: Automatic deployment to QA environment on merge to `main`
- **Production Deployment**: Manual, approval-gated releases with git tags

Learn more: [Pull Request Checks](./devops/pr_checks.md), [Continuous Integration](./devops/ci.md), [Continuous Delivery](./devops/cd.md)

### Flexible Configuration

Prefect deployments are configured via YAML with support for:

- Environment-specific parameters (QA vs PROD)
- Country-specific connectors (DE, AT, FR, PL, etc.)
- Table-level configuration (incremental vs full refresh)
- Schedule activation/deactivation (feature flags)

Learn more: [YAML Style Guide](./style_guides/yaml.md)

## 📚 Documentation Structure

This documentation is organized into several sections accessible via the navigation menu:

### Style Guides

Coding standards and best practices:

- [**Python Style Guide**](./style_guides/python.md) - Python code formatting, linting with ruff, type hints
- [**dlt Style Guide**](./style_guides/dlt.md) - Data extraction patterns, source/resource design, schema evolution, incremental loading
- [**YAML Style Guide**](./style_guides/yaml.md) - Prefect deployment configuration, DRY principles, feature flags

### How-Tos

Step-by-step guides for common tasks:

- [**How To Create A Pull Request**](./howto/pr.md) - PR workflow, naming conventions, review process
- [**How To Set Up Dev Environment**](./howto/setup.md) - Local development setup, testing connectors

### DevOps

CI/CD pipelines and deployment processes:

- [**Git Workflow**](./devops/git.md) - Trunk-based development, feature flags, branching strategy
- [**Pull Request Checks**](./devops/pr_checks.md) - Automated validation, integration testing
- [**Continuous Integration**](./devops/ci.md) - QA deployment, connector testing
- [**Continuous Delivery**](./devops/cd.md) - Production releases, approval gates
- [**Prefect**](./devops/prefect.md) - Flow testing, block management, secrets handling, Slack notifications

### Integrations

Connector-specific documentation:

- [**Adobe Analytics**](./integrations/adobe_analytics.md) - GCS-based ingestion, schema handling
- More integrations coming soon...

### Other Concepts

Advanced topics:

- [**Standard Integration Pattern (SIP)**](./other/sip.md) - Template for new data source integrations

### External Links

Quick access to related platforms:

- [**Elementary**](https://witty-pond-03a16a603.5.azurestaticapps.net) - Data quality monitoring
- [**dbt Docs**](https://deng-mkdocs-dev.svc.dglecom.net) - Transformation layer documentation
- **RBAC Docs** - Snowflake access management (coming soon)

## 🛠️ Technology Stack

| Component | Technology | Purpose |
|-----------|-------------|----------|
| **Orchestration** | Prefect 3.x (self-hosted on GKE) | Workflow scheduling, monitoring, retry logic |
| **Data Loading** | dlt | Data extraction, schema evolution, incremental loading |
| **Data Warehouse** | Snowflake (→ evaluating Data Lakehouse / file-based) | Analytics-ready data storage |
| **CI/CD** | Azure DevOps Pipelines | Automated testing, deployment |
| **Version Control** | Git (Azure Repos) | Source code management, trunk-based workflow |
| **Container Registry** | Azure Container Registry (current) → Google Artifact Registry (target) | Docker image storage for Prefect workers and flow images |
| **Secrets Management** | Azure Key Vault (current) → Google Secret Manager (target) + Prefect Blocks | Secure credential storage, access control, rotation |
| **Documentation** | MkDocs Material | Internal documentation site and architecture reference |

## 🎓 Getting Started

New to the Data Ingest Framework? Start here:

1. **Set Up Your Environment**: Follow the [setup guide](./howto/setup.md) to configure your local development environment
2. **Understand the Git Workflow**: Read our [trunk-based development guide](./devops/git.md)
3. **Review Style Guides**: Familiarize yourself with [Python](./style_guides/python.md) and [YAML](./style_guides/yaml.md) standards
4. **Create Your First PR**: Follow the [PR guide](./howto/pr.md) to contribute
5. **Explore Integrations**: Check existing [connector implementations](./integrations/adobe_analytics.md) as examples

## 🔗 Quick Links

| Resource | Description |
|----------|-------------|
| [:material-microsoft-azure-devops: Azure DevOps Repository](https://dglecom@dev.azure.com/dglecom/DataHub/_git/PENG-data-ingest-framework) | Source code repository |
| [:simple-prefect: Prefect UI](http://20.8.105.126:4200/dashboard) | Prefect Deployments/Flows/Runs |
| [:simple-snowflake: Snowflake](https://app.snowflake.com) | Data warehouse |
| [:material-chart-line: Elementary](https://witty-pond-03a16a603.5.azurestaticapps.net) | Data quality monitoring |
| [:simple-dbt: dbt Docs](https://deng-mkdocs-dev.svc.dglecom.net) | Transformation documentation |

## 💡 Philosophy & Principles

### Infrastructure as Code

All Prefect deployments, credentials, and configurations are version-controlled in Git. No manual Prefect UI changes - everything is deployed via CI/CD pipelines.

### Fail Fast, Fix Forward

Integration tests run on every PR to catch issues early. If production breaks, we fix forward with feature flags or hotfixes rather than reverting commits.

### Gradual Rollouts

Feature flags enable us to deploy code to production without activating it, test with manual triggers, then gradually roll out by country or table.

### Documentation First

Every new connector, pattern, or process is documented before (or immediately after) implementation. Knowledge sharing is critical for team scalability.

## 📧 Contact & Support

Have questions or need help? Reach out to the Platform Engineering team:

[Mail us! :fontawesome-solid-paper-plane:](mailto:florian.pape@douglas.com){ .md-button }

!!! note "Still under construction..."

    Just as the **Snowflake :simple-snowflake:** data platform is constantly evolving, this documentation is also subject to continuous changes and additions.

    Over the coming weeks and months, we will publish more content on:

    - Additional data source connectors (Salesforce, Google Ads, Meta Ads, etc.)
    - Advanced dlt patterns (custom transformations, data quality checks)
    - Prefect best practices (custom blocks, deployment strategies)
    - Troubleshooting guides and runbooks
    - Performance optimization techniques

    Therefore, **please forgive us** if we do not have all information completely available at the start. If you have exciting ideas for new content or if you're missing something, please drop us a line.
