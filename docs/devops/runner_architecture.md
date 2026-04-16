# :material-kubernetes: Argo Runner Architecture

The **Argo Runner Architecture** is the mechanism used to deploy Prefect connectors, register secrets, and run integration tests across all environments. It replaces direct Prefect CLI calls from Azure DevOps pipelines with Kubernetes Jobs orchestrated by **ArgoCD**.

## Background: Why Argo Runners?

Before the migration to **Google Cloud Platform (GCP)**, the CI/CD pipelines could execute Prefect operations (deploying flows, registering blocks) by calling the Prefect CLI or Python scripts directly from the Azure DevOps (ADO) pipeline agents. The agents and the Prefect server instances were both accessible within the same network.

After the GCP migration, this changed:

| Environment | Prefect Instance | GKE Cluster | ADO Agent Pool |
|---|---|---|---|
| **STG** (QA) | `prefect-stg` | `dbp07` | `kube-base-agent` (on `dbp07`) |
| **PRD** (Production) | `prefect-prd` | `dbp05` | `kube-base-agent` (on `dbp07`) |

The ADO pipeline agents run on `kube-base-agent`, which is hosted on the `dbp07` GKE cluster. While this allows direct communication with the STG Prefect instance (also on `dbp07`), **cross-cluster network policies** prevent any connection from `dbp07` to `dbp05`. This means the ADO pipelines **cannot communicate with the production Prefect instance** at all.

!!! danger "Cross-cluster isolation"
    The `dbp05` (production) cluster is completely isolated from `dbp07` (staging). No network traffic is permitted between clusters. This is a deliberate security boundary.

To solve this, we introduced **Argo Runners** — Kubernetes Jobs that execute on the **target cluster itself**, coordinated by ArgoCD. Since ArgoCD has access to both clusters, it can create and manage Jobs on `dbp05` (PRD) and `dbp07` (STG) alike. The ADO pipeline only needs to talk to the ArgoCD API to trigger a sync — it never communicates with Prefect directly.

```mermaid
graph LR
    ADO["ADO Pipeline<br/>(kube-base-agent on dbp07)"]
    ARGO["ArgoCD API<br/>(deploy.douglas.group)"]
    STG_JOB["K8s Job<br/>(dbp07 / prefect-stg)"]
    PRD_JOB["K8s Job<br/>(dbp05 / prefect-prd)"]
    STG_PREFECT["Prefect STG<br/>(dbp07)"]
    PRD_PREFECT["Prefect PRD<br/>(dbp05)"]

    ADO -->|"python argo.py run-sync"| ARGO
    ARGO -->|"sync app"| STG_JOB
    ARGO -->|"sync app"| PRD_JOB
    STG_JOB -->|"in-cluster"| STG_PREFECT
    PRD_JOB -->|"in-cluster"| PRD_PREFECT

    style ADO fill:#0078D4,color:#fff
    style ARGO fill:#EF7B4D,color:#fff
    style STG_JOB fill:#326CE5,color:#fff
    style PRD_JOB fill:#326CE5,color:#fff
    style STG_PREFECT fill:#024DFD,color:#fff
    style PRD_PREFECT fill:#024DFD,color:#fff
```

## Architecture Overview

### Runner Types

There are **four runner types**, each implemented as a Helm chart under `prefect/runner/`:

| Runner | Path | Purpose | Scope |
|---|---|---|---|
| **Deploy** | `prefect/runner/deploy/` | Runs `prefect deploy` to register deployments in Prefect | Per connector |
| **Blocks** | `prefect/runner/blocks/` | Executes a connector's `blocks.py` to register secrets in Prefect | Per connector |
| **Test** | `prefect/runner/test/` | Triggers `test_*` flow runs via the Prefect API | Per connector |
| **Global Blocks** | `prefect/runner/global-blocks/` | Executes the shared `prefect/blocks.py` for infrastructure-wide secrets | Per environment |

In addition, a **Shared** ApplicationSet deploys the Kustomize-generated ConfigMaps for all connectors into each namespace.

### Runner Docker Image

All runners share a single Docker image (`prefect-connector-runner`), built from `prefect/runner/Dockerfile`. The image extends the DevOps runner with:

- **Docker CLI** — needed by the deploy runner to build and push connector images during `prefect deploy`
- **Pipeline scripts** — `deploy.sh`, `run_deployments.py`, `deploy_blocks.py`, `secret_manager.py`, `global_blocks.py`
- **Shared workspace files** — `pyproject.toml`, `uv.lock`, `get_env.py`, `get_dlt_dir.py` (baked in so the deploy entrypoint can reconstruct a workspace without ConfigMaps)

The image is tagged per environment and commit:

| Pipeline | Tag format | Example |
|---|---|---|
| PR checks | `pr-{PR_ID}` | `pr-12345` |
| CI (merge to main) | `stg-{commit_sha}` | `stg-abc123def` |
| CD (production release) | `prd-{commit_sha}` | `prd-abc123def` |

### Commit SHA, Image Tag, and ArgoCD Revision

A single Git commit SHA connects three pieces of the system — the Docker image, the ArgoCD sync revision, and the `REVISION` environment variable inside the pod. Understanding how this SHA flows through the pipeline is essential for understanding why the mechanism works reliably.

#### The Flow

When the CI pipeline runs after a merge to `main`, it performs these steps:

1. **Commitizen bumps the version** and creates a beta tag (e.g. `1.5.0b1`). The pipeline then checks out this tag and resolves the commit SHA with `git rev-parse HEAD` — let's say `abc123`.
2. **The runner image is built and pushed** with the tag `stg-abc123`:
    ```bash
    docker-buildx \
      --file prefect/runner/Dockerfile \
      --tag "${ARGO_RUNNER_IMAGE}:stg-abc123" \
      --push .
    ```
3. **The pipeline calls `argo.py`** with `--revision abc123`:
    ```bash
    python .azure-pipelines/scripts/argo.py run-sync \
      --app-name "prefect-deploy-adjust-stg" \
      --revision "abc123"
    ```
4. **ArgoCD syncs the Application** to Git revision `abc123`. During rendering, ArgoCD exposes the resolved commit as the built-in variable `$ARGOCD_APP_REVISION`. The ApplicationSet's Helm values use this to construct the image tag:
    ```yaml
    # From the ApplicationSet template:
    - name: image.tag
      value: '{{ .environment }}-$ARGOCD_APP_REVISION'
    # Renders to: stg-abc123
    ```
5. **The Kubernetes Job starts** with the image `prefect-connector-runner:stg-abc123` — exactly the image that was pushed in step 2.

The same commit SHA also flows into the Helm `revision` value, which the Job template injects as the `REVISION` environment variable:

```yaml
# From the Job template (all four runner types):
- name: REVISION
  value: {{ .Values.revision | quote }}

# And in the ApplicationSet:
- name: revision
  value: $ARGOCD_APP_REVISION
# Renders to: abc123
```

This creates a deterministic chain: the pipeline builds an image at a specific commit, tells ArgoCD to sync to that commit, and ArgoCD uses the same commit to select the image tag. If any part of the chain uses a different SHA, the Job would either pull a non-existent image or run code from the wrong revision.

```mermaid
graph LR
    GIT["Git commit SHA<br/><code>abc123</code>"]
    IMG["Docker image tag<br/><code>stg-abc123</code>"]
    SYNC["ArgoCD sync revision<br/><code>abc123</code>"]
    HELM["Helm: image.tag<br/><code>stg-$ARGOCD_APP_REVISION</code>"]
    ENV["Pod env: REVISION<br/><code>abc123</code>"]

    GIT --> IMG
    GIT --> SYNC
    SYNC --> HELM
    HELM -->|"resolves to stg-abc123"| IMG
    SYNC --> ENV

    style GIT fill:#4CAF50,color:#fff
    style IMG fill:#2196F3,color:#fff
    style SYNC fill:#EF7B4D,color:#fff
    style HELM fill:#EF7B4D,color:#fff
    style ENV fill:#326CE5,color:#fff
```

For the CD pipeline, the flow is identical except the tag prefix is `prd-` instead of `stg-`. For PR pipelines, the image tag is `pr-{PR_ID}` (no commit SHA), because PR images are rebuilt on every push to the branch and the PR ID provides sufficient uniqueness.

#### Why `REVISION` Is Passed as an Environment Variable

The `REVISION` environment variable is not just metadata — it has a functional purpose inside the runner pods. The `get_env.py` script (baked into the runner image) uses it to generate a **Prefect environment identifier**, which is embedded into Docker image tags and deployment names built by `prefect deploy`.

Inside the runner pod, there is no `.git` directory — the code arrives via ConfigMaps, not a Git clone. When `get_env.py` tries to call `git rev-parse HEAD` to determine the current commit, it fails silently and falls back to reading the `REVISION` environment variable instead:

```python
def get_short_git_hash(length: int = 3) -> str:
    try:
        repo = git.Repo(Path.cwd())
        return repo.git.rev_parse("HEAD", short=length)
    except (git.GitCommandError, git.InvalidGitRepositoryError):
        commit = os.environ.get("REVISION")
        return commit[:length] if commit else "unknown"
```

Without `REVISION`, every connector image built inside the runner would be tagged `dev-YYMMDD-unknown` instead of the correct version or commit-based identifier. This would break image caching, make it impossible to trace a running container back to the source code that produced it, and potentially cause Prefect to reuse stale images.

### ConfigMaps

Each connector has a `kustomization.yaml` that generates a Kubernetes ConfigMap containing the connector's source files. This ConfigMap is mounted into the runner pods at runtime.

```
prefect/connectors/my_connector/kustomization.yaml
    → generates ConfigMap: my-connector-connector
    → mounted at /opt/connector (blocks runner)
    → mounted at /workspace/prefect/connectors/{name}/ (deploy runner via init container)
```

The **Shared** ApplicationSet ensures that these ConfigMaps are automatically deployed to the cluster, so they are available when the runner Jobs start.

!!! info "Why ConfigMaps instead of baking connector code into the image?"
    Baking each connector into the runner image would require rebuilding the image for every connector change and bloating its size. ConfigMaps allow each connector's files to be independently deployed and updated by ArgoCD, with only the runner image being shared.

## ArgoCD ApplicationSets

The runner Jobs are managed by **ArgoCD ApplicationSets** defined in the `git-dgl-c-argocd-configuration` repository under `applications/services/prefect/runner/data-ingest-framework/`. There are two sets — one for the **main branch** (CI/CD) and one for **pull requests** (PR checks).

### Main Branch ApplicationSets (`main/`)

These target the stable environments (STG and PRD) and track the `main` branch.

**Generators used**:

- **List Generator** — enumerates the environments (stg on `dbp07`, prd on `dbp05`)
- **Matrix Generator** — combines the list generator with a Git Generator that discovers connectors from `prefect/connectors/*`
- For the **Global Blocks** runner, only the list generator is used (no per-connector dimension)

**Apps per connector per environment** (main):

| App name pattern | Runner type | Deployment pattern |
|---|---|---|
| `prefect-blocks-{connector}-{env}` | Blocks | — |
| `prefect-deploy-{connector}-{env}` | Deploy | `*_qa` (stg) / `*_prod` (prd) |
| `prefect-test-deploy-{connector}-prd` | Deploy | `test_*` (prd only) |
| `prefect-test-{connector}-{env}` | Test | — |
| `prefect-blocks-{env}` | Global Blocks | — |
| `prefect-shared-cm-{cluster}-{env}` | Shared (ConfigMaps) | — |

!!! note "Production has an extra deploy runner"
    On PRD, an additional deploy runner (`prefect-test-deploy-{connector}-prd`) deploys the `test_*` flows. On STG, this is handled during PR checks.

### PR Branch ApplicationSets (`pr/`)

These target the STG environment only and use a **Pull Request Generator** for Azure DevOps.

**Generators used**:

- **Pull Request Generator** — watches for open PRs in `PENG-data-ingest-framework` and produces variables like `{{ .number }}` (PR ID) and `{{ .branch }}`
- **Matrix Generator** — combines the PR generator with a Git Generator that discovers connectors from the PR branch

**Apps per connector per PR**:

| App name pattern | Runner type | Deployment pattern |
|---|---|---|
| `prefect-blocks-{connector}-{PR_ID}-stg` | Blocks | — |
| `prefect-deploy-{connector}-{PR_ID}-stg` | Deploy | `test_*` |
| `prefect-test-{connector}-{PR_ID}-stg` | Test | — |
| `prefect-blocks-{PR_ID}-stg` | Global Blocks | — |
| `prefect-shared-cm-{PR_ID}-{cluster}-stg` | Shared (ConfigMaps) | — |

!!! info "PR resources are namespaced by PR ID"
    All PR-scoped resources use a `pr-{PR_ID}-` prefix to avoid collisions between multiple open PRs. When the PR is closed, ArgoCD automatically removes the associated Applications.

### Summary: Total Runner Count

| Scope | Formula | Example (5 connectors) |
|---|---|---|
| **Per PR** | 1 global-blocks + 1 shared + N × 3 (blocks, deploy, test) | 1 + 1 + 15 = **17** |
| **Per environment (stg/prd)** | 1 global-blocks + 1 shared + N × 3 (blocks, deploy, test) | 1 + 1 + 15 = **17** |
| **PRD extra** | + N × 1 (test-deploy) | + 5 = **5** |

## How Runners Execute

### Deploy Runner

The deploy runner is the most complex. It reconstructs a working directory inside the pod to run `prefect deploy`:

```mermaid
sequenceDiagram
    participant ADO as ADO Pipeline
    participant Argo as ArgoCD
    participant Init as Init Container<br/>(gcloud SDK)
    participant Main as Main Container<br/>(runner image)
    participant Prefect as Prefect Server

    ADO->>Argo: argo.py run-sync --app-name prefect-deploy-{connector}-{env}
    Argo->>Init: Create Job with init container
    Init->>Init: gsutil cp connector files → /workspace/
    Init->>Main: handoff via emptyDir volume
    Main->>Main: Copy shared workspace files from /opt/workspace/
    Main->>Main: prefect deploy -n "{pattern}" --prefect-file /workspace/prefect/connectors/{name}/prefect.yaml
    Main->>Prefect: Register deployments (in-cluster)
```

**Steps**:

1. An **init container** (Google Cloud SDK) syncs connector files into an `emptyDir` volume at `/workspace/`
2. The **main container** copies shared build files (`pyproject.toml`, `uv.lock`, helper scripts) from the baked-in `/opt/workspace/`
3. The entrypoint (`deploy.sh`) runs `prefect deploy` with the appropriate naming pattern and `prefect.yaml` path

**Deployment patterns**:

| Environment | Pattern | What it deploys |
|---|---|---|
| STG (via CI) | `*_qa` | QA deployments |
| PRD (via CD) | `*_prod` | Production deployments |
| PRD test (via CD) | `test_*` | Integration test deployments on PRD |
| STG PR (via PR checks) | `test_*` | Integration test deployments for the PR |

### Blocks Runner

The blocks runner registers connector-specific secrets in Prefect. When ArgoCD syncs a blocks runner app, it creates a Kubernetes Job that mounts the connector's ConfigMap at `/opt/connector/` and executes:

```bash
python /opt/scripts/deploy_blocks.py \
    --blocks-path /opt/connector/blocks.py \
    --key-file "$GCP_READER_SA_B64"
```

The heavy lifting happens inside `deploy_blocks.py` — a script that combines static code analysis, secret management, and dynamic module loading into a single automated workflow. The following section explains how it works in detail.

### Global Blocks Runner

The global blocks runner works identically, but instead of mounting a connector-specific ConfigMap, it runs the shared `prefect/blocks.py` (baked into the runner image as `/opt/scripts/global_blocks.py`). This registers infrastructure-wide secrets such as Docker registry credentials for Azure Container Registry and Google Artifact Registry — secrets that every connector needs but that are not connector-specific.

### Test Runner

The test runner triggers integration test flow runs. It executes `python run_deployments.py --deployment test_{connector_name}`, which calls the Prefect API to create flow runs for all deployments matching the `test_*` pattern. The script polls the Prefect API at regular intervals until every flow run reaches a terminal state. If any flow run finishes in a `Failed` or `Crashed` state, the script exits with a non-zero code, which causes the Kubernetes Job to fail and the ADO pipeline step to report an error.

## Deep Dive: `deploy_blocks.py`

The `deploy_blocks.py` script is the engine behind the blocks runner. Its job is deceptively simple — execute a connector's `blocks.py` file so that Prefect blocks (credentials, connection details) get registered with the Prefect server. The complexity lies in the fact that every `blocks.py` references environment variables containing sensitive values (API keys, private keys, database passwords), and those values must be present in the process environment *before* the module is executed. In a CI/CD context, the script must figure out which variables are needed, fetch them from GCP Secret Manager, and inject them — all without any manual configuration.

### Command-Line Interface

The script accepts the following arguments:

| Argument | Required | Description |
|---|---|---|
| `--blocks-path` | Yes | Path to the connector's `blocks.py` file |
| `--key-file` | No | Base64-encoded GCP service account key for Secret Manager authentication |
| `--project-id` | No | GCP project ID (required when using ADC instead of a key file) |
| `--user` | No | User email for ADC authentication with OAuth2 fallback |

In the Kubernetes runner context, only `--blocks-path` and `--key-file` are used. The service account key is injected as a Kubernetes Secret (`gcp-reader-sa`) and passed to the container as the `GCP_READER_SA_B64` environment variable. The `--project-id` and `--user` flags are designed for local development, where a developer may not have a service account key and instead authenticates via Application Default Credentials.

### Execution Flow

When the script starts, it performs the following steps in order:

```mermaid
graph TD
    A["1. Parse CLI arguments"] --> B["2. Load connector module<br/>(importlib, no execution yet)"]
    B --> C["3. AST-analyse blocks.py<br/>(detect env var references)"]
    C --> D{"4. Development or<br/>production?"}
    D -->|Development| E["5a. Interactive prompts<br/>or .env file"]
    D -->|Production| F["5b. Initialise Secret Manager<br/>and load secrets"]
    E --> G["6. Validate PREFECT_API_URL"]
    F --> G
    G --> H["7. Execute blocks.py module<br/>(registers blocks in Prefect)"]
```

**Step 1 – Argument parsing.** The script builds its argument parser by extending the `secret_manager` module's parser (which provides `--key-file`, `--project-id`, and `--user`) with the `--blocks-path` flag.

**Step 2 – Module loading.** The connector's `blocks.py` is loaded as a Python module using `importlib.util.spec_from_file_location()`, but it is *not executed yet*. The script adds the connector's parent directory to `sys.path` so that relative imports within `blocks.py` (such as `from config import ...` or `from models import ...`) resolve correctly. It also injects the `decode_secret` function into Python's `builtins`, making it available inside `blocks.py` without an explicit import — this is how `blocks.py` files can call `decode_secret("MY_SECRET")` directly.

**Step 3 – AST analysis.** This is the critical step that makes the whole mechanism work without any manual configuration. The script reads the source code of `blocks.py` and uses Python's `ast` module to find every environment variable reference. This is described in detail in the [AST-Based Variable Detection](#ast-based-variable-detection) section below.

**Step 4 – Environment detection.** The script inspects the `PREFECT_API_URL` setting to decide whether it is running in a development or production context. If the URL is unset, points to `localhost`, or contains `prefect-dev`, the script assumes development mode. Any other URL (including `prefect-stg` and `prefect-prd`) is treated as production.

**Step 5a – Development mode.** In development, the script uses the `questionary` library to interactively prompt the developer for each missing variable. Alternatively, the developer can point it at a `.env` file or simply view the list of required variables and set them manually. Values entered interactively can be saved to a `.env` file for future runs.

**Step 5b – Production mode.** In production (inside the Kubernetes runner), the script initialises the `SecretManagerClient` from the `secret_manager` module, authenticating with the base64-encoded service account key passed via `--key-file`. It then iterates over the list of required variables, converts each variable name to kebab-case (e.g. `SNOWFLAKE_PRIVATE_KEY` → `snowflake-private-key`), and fetches the corresponding secret from GCP Secret Manager. Each fetched value is injected into the process environment via `os.environ`. Variables that are already set are skipped; missing secrets are logged as warnings.

**Step 6 – Prefect API URL validation.** The script reads `PREFECT_API_URL` and logs it. This URL encodes which Prefect environment the runner is targeting — for example, `http://prefect-server.prefect-stg.svc.cluster.local:4200/api` for STG or `http://prefect-server.prefect-prd.svc.cluster.local:4200/api` for PRD. The environment detection in step 4 already uses this URL to distinguish development from production; here the script validates that it is actually set and logs it for traceability, so the pipeline output clearly shows which Prefect instance the blocks are being registered against.

**Step 7 – Module execution.** Finally, the script calls `spec.loader.exec_module(module)` to actually run the connector's `blocks.py`. At this point, all required environment variables are in place, so calls like `os.environ.get("SNOWFLAKE_PRIVATE_KEY")` and `decode_secret("MY_API_TOKEN")` return the correct values. The `blocks.py` module creates Prefect Block objects and calls `.save()` on each one, registering them with the Prefect server. After execution, the script restores the root logger configuration (in case `blocks.py` modified it) and reports success.

### AST-Based Variable Detection

The most interesting part of `deploy_blocks.py` is how it discovers which environment variables a connector's `blocks.py` needs — without actually executing the file. This is done through **Abstract Syntax Tree (AST) analysis**, which parses the Python source code into a tree structure that the script can inspect programmatically.

#### Why AST Instead of Regex or Execution?

One might wonder why the script doesn't simply execute `blocks.py` and catch `KeyError` exceptions for missing variables, or use a regular expression to find `os.environ.get("...")` calls. Both approaches have significant drawbacks:

- **Execution-based detection** would fail on the first missing variable, requiring multiple re-runs to discover all variables. Worse, it would have side effects — partial block registrations, API calls to source systems with invalid credentials, and so on.
- **Regex-only detection** works for simple cases like `os.environ.get("MY_VAR")`, but breaks when variable names are constructed dynamically — for instance, inside a loop that iterates over a list of country codes.

AST analysis gives the best of both worlds: it reads the code structure without executing it, and it can follow variable assignments and loop expansions to resolve dynamically constructed variable names.

#### Static Detection

The first pass uses a straightforward regular expression to find standard environment variable access patterns in the source text:

```python
r'(?:os\.environ\.get|os\.getenv|decode_secret)\(\s*["\']([A-Z][A-Z0-9_]*)["\']'
```

This catches the three common patterns used in `blocks.py` files:

- `os.environ.get("SNOWFLAKE_PRIVATE_KEY")`
- `os.getenv("SNOWFLAKE_PRIVATE_KEY")`
- `decode_secret("SNOWFLAKE_PRIVATE_KEY")`

Any variable name that is a simple string literal argument to one of these functions is captured directly. This handles the majority of cases.

#### Dynamic Detection via AST

Some connectors use loops to register blocks for multiple countries or entities, constructing variable names dynamically with f-strings. For example, a connector might have:

```python
countries = ["DE", "AT", "FR"]

for country in countries:
    api_key = decode_secret(f"MY_CONNECTOR_{country}_API_KEY")
    # ... register block for this country
```

A regex cannot resolve `f"MY_CONNECTOR_{country}_API_KEY"` because the actual variable names — `MY_CONNECTOR_DE_API_KEY`, `MY_CONNECTOR_AT_API_KEY`, `MY_CONNECTOR_FR_API_KEY` — only materialise at runtime. This is where the AST analysis becomes essential.

The script parses the entire `blocks.py` file into an AST and then walks the tree to build a **context dictionary** of variable assignments. When it encounters a top-level assignment like `countries = ["DE", "AT", "FR"]`, it records `{"countries": ["DE", "AT", "FR"]}` in the context. Simple string assignments like `prefix = "MY_CONNECTOR"` are recorded similarly.

Next, the script looks for `for` loops. When it finds a `for country in countries:` loop, it resolves `countries` from the context to `["DE", "AT", "FR"]`. For each value in that list, it creates a copy of the context with the loop variable bound to the current value (`country = "DE"`, then `country = "AT"`, then `country = "FR"`). It also inspects the loop body for additional assignments that might contribute to variable name construction.

Within each iteration context, the script looks for calls to `os.environ.get()`, `os.getenv()`, or `decode_secret()` where the argument is an f-string (`ast.JoinedStr`). It expands the f-string by substituting each `FormattedValue` node with the corresponding value from the context. For example, with `country = "DE"`, the f-string `f"MY_CONNECTOR_{country}_API_KEY"` expands to the concrete string `MY_CONNECTOR_DE_API_KEY`.

The result is a complete list of environment variable names, including those that are dynamically generated — all without running a single line of connector code.

#### Filtering and Exclusions

After collecting variables from both static and dynamic detection, the script applies two filters:

1. **Placeholder exclusion**: Any variable name containing double underscores (`__`) is treated as an unresolved placeholder (e.g. `__COUNTRY__`) and is filtered out. This prevents the script from trying to fetch nonsensical secrets when AST expansion could not fully resolve a variable name.
2. **System exclusion**: `PREFECT_API_URL` is always excluded, because it is set by the Kubernetes Job environment, not by Secret Manager.

### The Secret Manager Module (`secret_manager.py`)

The `deploy_blocks.py` script delegates all GCP authentication and secret retrieval to the `secret_manager` module. This module provides the `SecretManagerClient` class — a thin wrapper around the Google Cloud Secret Manager API — along with two utility functions (`read_secret` and `decode_secret`) that are used both by `deploy_blocks.py` itself and directly inside connector `blocks.py` files.

Understanding this module is important for developers, because the naming convention it enforces determines *how* secrets must be stored in GCP Secret Manager for the automated mechanism to find them.

!!! info "Local development does not use Secret Manager"
    When you run `deploy_blocks.py` locally, it operates in **development mode** and does **not** connect to GCP Secret Manager at all. Instead, the script prompts you for each required value interactively (or loads them from a `.env` file). Secret Manager is only used inside the Kubernetes runners during CI/CD. See [Running `deploy_blocks.py` Locally](#running-deploy_blockspy-locally) for the full local workflow.

#### Authentication Strategies (Production Only)

The `SecretManagerClient` supports two authentication methods, chosen automatically based on the arguments passed to `deploy_blocks.py`. These are only relevant in production (inside the Kubernetes runner) — local development skips Secret Manager entirely.

**Service Account Key (Production / CI/CD)**

In the Kubernetes runner, the `--key-file` argument receives a **base64-encoded JSON service account key**. The client decodes the base64 string, parses the resulting JSON to extract the `project_id`, and creates Google Cloud credentials using `google.oauth2.service_account.Credentials.from_service_account_info()`. These credentials are then used to construct a `secretmanager.SecretManagerServiceClient` that can read secrets from the GCP project.

The service account key itself is stored as a Kubernetes Secret called `gcp-reader-sa` in each Prefect namespace (`prefect-stg`, `prefect-prd`). The Job template mounts this secret as the `GCP_READER_SA_B64` environment variable, which `deploy_blocks.py` passes through as `--key-file "$GCP_READER_SA_B64"`. This means the runner authenticates with a per-namespace, least-privilege service account that has only `secretmanager.secretAccessor` permissions on the relevant GCP project.

**Application Default Credentials (ADC)**

When no `--key-file` is provided but `--project-id` and `--user` are, the client falls back to **Application Default Credentials (ADC)**. It first tries `google.auth.default()`, which works if the developer has previously run `gcloud auth application-default login`. If ADC is not available and a `--user` email was provided, the client initiates an interactive OAuth2 browser flow — it opens a browser window for Google authentication and caches the resulting credentials at the standard ADC location (`~/.config/gcloud/application_default_credentials.json`) for future use. This means a developer only needs to authenticate once; subsequent runs reuse the cached credentials.

#### The Naming Convention: Underscores to Dashes

The central mechanism that connects a connector's `blocks.py` to GCP Secret Manager is a **naming convention**. When `deploy_blocks.py` discovers that `blocks.py` references an environment variable — say `SNOWFLAKE_PRIVATE_KEY` — it needs to look up the corresponding secret in GCP Secret Manager. But GCP Secret Manager has its own naming rules: secret IDs may only contain lowercase letters, digits, and dashes (no underscores, no uppercase).

The conversion rule is straightforward:

> **UPPER_SNAKE_CASE** → **lower-kebab-case**

The `_env_var_to_secret_name` function (present in both `deploy_blocks.py` and `secret_manager.py`) performs this transformation:

```python
def _env_var_to_secret_name(env_var: str) -> str:
    return env_var.lower().replace("_", "-")
```

This means:

| Environment variable in `blocks.py` | Secret name in GCP Secret Manager |
|---|---|
| `SNOWFLAKE_PRIVATE_KEY` | `snowflake-private-key` |
| `SNOWFLAKE_PRIVATE_KEY_PASSPHRASE` | `snowflake-private-key-passphrase` |
| `ADJUST_API_TOKEN` | `adjust-api-token` |
| `META_APP_SECRET` | `meta-app-secret` |
| `PREFECT_GAR_SERVICE_ACCOUNT` | `prefect-gar-service-account` |

!!! warning "The naming must match exactly"
    If your `blocks.py` uses `os.environ.get("MY_CONNECTOR_API_KEY")`, the secret in GCP Secret Manager **must** be named `my-connector-api-key`. If you name it `my_connector_api_key` or `MY_CONNECTOR_API_KEY`, the runner will not find it and the blocks registration will fail.

#### How `read_secret` Works

The `read_secret` function is the primary way secrets are fetched in production. It implements a layered lookup with a fallback:

1. **Try GCP Secret Manager first.** If the `SecretManagerClient` is initialised (i.e. a `--key-file` or ADC was provided), the function calls the Secret Manager API to fetch `projects/{project_id}/secrets/{name}/versions/latest`. It always fetches the `latest` version.
2. **Fall back to environment variables.** If Secret Manager is not available or the secret does not exist, the function checks `os.environ` for a variable with the same name. This allows developers to set secrets directly as environment variables when working locally — no GCP access required.
3. **Exit or return None.** If `required=True` (the default) and neither source produces a value, the script exits with an error. If `required=False`, it returns `None` and logs a warning.

This fallback design means the same `blocks.py` file works in three contexts: inside a Kubernetes runner (Secret Manager), in local development with a `.env` file (environment variables), and in local development with GCP access (Secret Manager via ADC).

#### How `decode_secret` Works

Some secrets — particularly private keys — are multi-line values that cannot survive the environment variable injection pipeline unmodified. Azure Pipelines, Kubernetes ConfigMaps, and shell environments can all mangle multi-line strings. To avoid this, such values are stored base64-encoded, both in GCP Secret Manager and when passed as environment variables.

The `decode_secret` function handles this decoding:

```python
def decode_secret(env_var: str) -> str | None:
    raw = os.environ.get(env_var)
    if raw:
        return base64.b64decode(raw).decode("utf-8")
    return None
```

When a connector's `blocks.py` calls `decode_secret("SNOWFLAKE_PRIVATE_KEY")`, the function reads the environment variable (which was populated by `deploy_blocks.py` from Secret Manager or from the developer's input), base64-decodes it, and returns the original multi-line private key string.

!!! info "When to use `os.environ.get` vs `decode_secret`"
    Use `decode_secret("VAR")` when the secret is a multi-line value (private keys, certificates, JSON blobs) that is stored base64-encoded. Use `os.environ.get("VAR")` for simple single-line values (API tokens, passwords, URLs). The AST analysis in `deploy_blocks.py` treats both patterns equally — it detects both as environment variable references and fetches the corresponding secret from Secret Manager.

#### The Singleton Pattern

The `secret_manager` module uses a module-level singleton (`_state.client`) that is initialised once by `deploy_blocks.py` at startup and then shared across all subsequent calls. This means:

- `initialise(args)` is called once, creating the `SecretManagerClient` with the provided credentials
- `read_secret(name)` and other functions use the cached client without re-authenticating
- Multiple calls to `initialise()` are safe — only the first one creates the client

The `deploy_blocks.py` script also injects `decode_secret` into Python's `builtins`, making it available inside any `blocks.py` without an explicit import. This is why connector `blocks.py` files can call `decode_secret("MY_SECRET")` directly — it was placed there before the module was executed.

### What Developers Must Do When Adding Secrets

When you add or modify a connector's `blocks.py`, the automated mechanism handles most of the work — but it relies on you having correctly stored the secrets in GCP Secret Manager. Here is the complete workflow:

#### Step 1: Write Your `blocks.py`

Use `os.environ.get()` for simple string secrets and `decode_secret()` for base64-encoded values:

```python
from secret_manager import decode_secret

# Simple string secret — stored as plain text in Secret Manager
api_token = os.environ.get("MY_CONNECTOR_API_TOKEN")

# Multi-line secret — stored base64-encoded in Secret Manager
private_key = decode_secret("SNOWFLAKE_PRIVATE_KEY")
```

You do **not** need to import `secret_manager` in most cases — `decode_secret` is injected into builtins by `deploy_blocks.py`. However, including the import makes the file self-contained and allows IDE autocompletion.

#### Step 2: Create the Secrets in GCP Secret Manager

For each environment variable your `blocks.py` references, create a corresponding secret in GCP Secret Manager with the kebab-case name:

| Your code | Create this secret |
|---|---|
| `os.environ.get("MY_CONNECTOR_API_TOKEN")` | `my-connector-api-token` |
| `decode_secret("SNOWFLAKE_PRIVATE_KEY")` | `snowflake-private-key` |

The secret must exist in the GCP project that the runner's service account has access to. If the secret is needed in both STG and PRD, it must exist in both projects (since each environment uses a separate GCP project with its own Secret Manager).

!!! tip "Shared secrets"
    Some secrets like `snowflake-private-key` are used by multiple connectors. These only need to exist once in Secret Manager — every connector's `blocks.py` that references `SNOWFLAKE_PRIVATE_KEY` will resolve to the same secret.

#### Step 3: Update `kustomization.yaml`

Make sure your `blocks.py` is listed in the connector's `kustomization.yaml` so it gets packaged into the ConfigMap:

```yaml
configMapGenerator:
  - name: my-connector-connector
    options:
      disableNameSuffixHash: true
    files:
      - blocks.py    # Must be listed here
      - ...
```

#### Step 4: Verify

You can verify the mechanism locally before pushing:

1. **Check AST detection** — Run `deploy_blocks.py` in development mode to see which variables it detects:
    ```bash
    python prefect/deploy_blocks.py --blocks-path prefect/connectors/my_connector/blocks.py
    ```
    The script will list all detected environment variables and, in development mode, prompt you for values or let you load from a `.env` file.

2. **Check Secret Manager naming** — For each detected variable, verify that the kebab-case secret exists:
    ```bash
    gcloud secrets describe my-connector-api-token --project=<project_id>
    ```

3. **Push and watch the pipeline** — The ADO pipeline will call `argo.py run-sync` for the blocks runner. The pod logs (streamed back to the pipeline output) will show which secrets were loaded, which were already set, and which failed.

#### Common Mistakes

| Mistake | Symptom | Fix |
|---|---|---|
| Secret name uses underscores instead of dashes | `SecretNotFound` or `missing` in runner logs | Rename the secret to kebab-case (e.g. `my_secret` → `my-secret`) |
| Secret name uses uppercase | `SecretNotFound` | Use all lowercase (e.g. `MY-SECRET` → `my-secret`) |
| Secret not created in the right GCP project | Works on STG but fails on PRD (or vice versa) | Create the secret in both the STG and PRD GCP projects |
| `blocks.py` not listed in `kustomization.yaml` | ConfigMap doesn't contain `blocks.py`, runner fails with `FileNotFoundError` | Add `blocks.py` to the `files` list |
| New file added to connector but not to kustomization | `ImportError` inside `blocks.py` (e.g. `from models import ...`) | Add the missing file to `kustomization.yaml` |
| Secret value not base64-encoded but `decode_secret` is used | `binascii.Error` or garbled output | Base64-encode the value before storing it in Secret Manager |

### Example: End-to-End Walkthrough

To make the mechanism concrete, here is what happens when the CI pipeline deploys blocks for the `adjust` connector:

1. The ADO pipeline calls `argo.py run-sync --app-name prefect-blocks-adjust-stg --revision abc123`
2. ArgoCD syncs the app, creating a Kubernetes Job in the `prefect-stg` namespace on `dbp07`
3. The Job mounts the `adjust-connector` ConfigMap at `/opt/connector/` and starts the runner container
4. The container executes: `python deploy_blocks.py --blocks-path /opt/connector/blocks.py --key-file "$GCP_READER_SA_B64"`
5. `deploy_blocks.py` reads `/opt/connector/blocks.py` and AST-analyses it, finding: `ADJUST_API_TOKEN`, `SNOWFLAKE_PRIVATE_KEY`, `SNOWFLAKE_PRIVATE_KEY_PASSPHRASE`
6. It authenticates to GCP Secret Manager using the base64-encoded service account key
7. It fetches `adjust-api-token`, `snowflake-private-key`, and `snowflake-private-key-passphrase` from Secret Manager and sets them as environment variables
8. It executes the `blocks.py` module, which creates `SnowflakeConnector` and other Prefect Block objects and calls `.save()` on each
9. The blocks are now registered in Prefect STG and available for the connector's flows
10. The Job completes successfully, ArgoCD reports the app as `Synced + Healthy`, and the ADO pipeline step moves on

## Pipeline Integration

### How ADO Pipelines Trigger Runners

All three pipelines (PR, CI, CD) use the same mechanism to trigger runners — the `argo.py` script located at `.azure-pipelines/scripts/argo.py`. This script is the sole point of contact between the ADO pipeline and ArgoCD. The pipeline never communicates with Prefect, Kubernetes, or any cluster workload directly. Instead, it talks exclusively to the ArgoCD REST API, which in turn manages the Kubernetes resources on the target cluster.

```bash
python .azure-pipelines/scripts/argo.py run-sync \
    --app-name "prefect-deploy-{connector}-{env}" \
    --revision "{commit_sha}"
```

!!! tip "Retries"
    The ADO pipeline steps that call `argo.py` have `retryCountOnTaskFailure` configured (typically 1–2 retries) to handle transient ArgoCD or cluster issues.

## Deep Dive: `argo.py`

### Why This Script Exists

The challenge is straightforward: the ADO pipeline needs to tell ArgoCD "sync this Application to this exact Git revision, wait until the Kubernetes Job it creates has finished, and show me the output". ArgoCD's own CLI (`argocd sync`) can trigger a sync, but it does not wait for a *Job inside the Application* to complete — it only waits for the ArgoCD Application itself to become healthy. Since our runners are one-shot Kubernetes Jobs (not long-running Deployments), the Application reaches `Synced` as soon as the Job manifest is applied, long before the Job has actually run to completion. We need a more granular orchestration layer that understands the lifecycle of the underlying Job.

The `argo.py` script provides exactly this. It is a lightweight Python wrapper around the ArgoCD REST API that chains several polling operations together to give the ADO pipeline a synchronous, blocking experience: "call this, and either the Job succeeds or the pipeline step fails".

### Authentication

The script authenticates to the ArgoCD REST API using two environment variables:

| Variable | Description |
|---|---|
| `ARGO_API_TOKEN` | Bearer token with permissions to sync Applications |
| `ARGO_API_URL` | Base URL of the ArgoCD server (defaults to `https://deploy.douglas.group`) |

The token is **not** stored in Azure DevOps variable groups. Instead, each pipeline job fetches it at runtime from **GCP Secret Manager** using the `fetch-gcp-secret.yml` template step. This keeps the token short-lived and avoids exposing it across pipeline stages. Every pipeline step that calls `argo.py` is preceded by a `fetch-gcp-secret.yml` step that retrieves the `argo-api-token` secret and stores it in the `ARGO_API_TOKEN` pipeline variable.

The script creates an authenticated `requests.Session` with the bearer token attached as a default header. All subsequent API calls reuse this session.

### Subcommands

The script exposes five subcommands that can be used independently or chained together. In practice, the pipelines almost exclusively use `run-sync`, which orchestrates the other four in sequence. However, the individual commands are available for debugging and manual operations.

#### `sync` — Trigger a Sync

```bash
python argo.py sync --app-name prefect-deploy-adjust-stg --revision abc123
```

Sends a `POST` request to `/api/v1/applications/{app_name}/sync` with the specified Git revision. This tells ArgoCD to reconcile the Application's live state with the desired state at that exact commit.

Two flags control how aggressively ArgoCD reconciles:

- **`--prune`** enables removal of Kubernetes resources that no longer exist in the Git repository. This is useful when a connector is renamed or deleted — without pruning, the old ConfigMap or Job would linger in the cluster.
- **`force`** (always enabled by `run-sync`) instructs ArgoCD to `kubectl replace --force` the resources, even if the Application is already `Synced`. This is critical for the runner mechanism: Kubernetes Jobs are immutable once created — you cannot update a completed Job's spec. Force-replacing deletes the old Job and creates a new one, effectively re-running it. Without this flag, syncing an already-synced Application would be a no-op, and the previous Job's completed state would remain forever.

!!! info "Why `force=True` matters"
    Consider the CI pipeline deploying the `adjust` connector. The first sync creates a Job that runs `prefect deploy`, the Job completes, and the Application is `Synced + Healthy`. Later, a new commit arrives and the pipeline triggers another sync at the new revision. Without `force`, ArgoCD sees that the Job manifest hasn't changed (same Helm chart, same values template) and skips it — the old completed Job stays, and no new deployment happens. With `force`, ArgoCD deletes the existing Job and creates a fresh one, which Kubernetes schedules immediately.

#### `wait-for-sync` — Poll Until Synced

```bash
python argo.py wait-for-sync --app-name prefect-deploy-adjust-stg --timeout 300
```

Polls `GET /api/v1/applications/{app_name}` at regular intervals (default: every 15 seconds) until the Application reaches `Synced + Healthy` or `Synced + Succeeded`, or until the timeout expires (default: 300 seconds).

This function solves a subtle timing problem. After `trigger_sync` returns, there is a brief window where ArgoCD has accepted the sync request but has not yet started the operation. During this window, the Application's `operationState.phase` still holds the value from the *previous* sync (typically `Succeeded`). A naive implementation that checks for `phase == Succeeded` would immediately return, falsely concluding that the new sync is already done.

To prevent this, `wait_for_sync` operates in two phases:

1. **Phase 1 — Wait for registration.** The function records the `operationState.startedAt` timestamp before the sync is triggered. It then polls until ArgoCD reports a *different* `startedAt` value — proving that a new operation has begun. Only then does it proceed to phase 2.
2. **Phase 2 — Wait for completion.** The function polls until the sync status is `Synced` and either the health is `Healthy` or the phase is `Succeeded`. If the health becomes `Degraded` or the phase becomes `Failed`, the function exits with code 1, failing the pipeline step.

#### `wait-for-job` — Poll Until the Kubernetes Job Finishes

```bash
python argo.py wait-for-job --app-name prefect-deploy-adjust-stg --timeout 1800
```

While `wait-for-sync` confirms that ArgoCD has applied the manifests to the cluster, it does not tell us whether the *Kubernetes Job* inside the Application has actually finished its work. A Job can be `Synced` (manifest matches desired state) while still actively running its pod.

`wait_for_job` bridges this gap. It polls the ArgoCD **resource tree** (`GET /api/v1/applications/{app_name}/resource-tree`), which returns a list of all Kubernetes resources managed by the Application. The function looks for a resource with `kind: Job` and `group: batch`, then fetches the live resource manifest to inspect the Job's `.status` fields:

- **`succeeded > 0`** → the Job completed successfully. The function returns, and the pipeline step continues.
- **`failed > 0`** → the Job failed. The function logs an error. The subsequent `fetch_pod_logs` call will print the container output so the developer can diagnose the issue.
- **`active > 0`** → the Job is still running. The function sleeps and polls again.

The default timeout is 1800 seconds (30 minutes), which accommodates long-running deploy runners that need to build and push Docker images.

#### `print-logs` — Fetch Pod Logs

```bash
python argo.py print-logs --app-name prefect-deploy-adjust-stg
```

After the Job completes (whether successfully or not), the pipeline needs to show the developer what happened inside the pod. `fetch_pod_logs` retrieves the resource tree, identifies all `Pod` resources, and streams each pod's logs through the ArgoCD logs endpoint (`GET /api/v1/applications/{app_name}/logs`).

The logs are printed to stdout line by line, which means they appear directly in the Azure Pipelines step output. This is critical for debugging: if a `blocks.py` execution fails because a secret is missing, or if `prefect deploy` fails because of a Dockerfile syntax error, the error message appears right in the pipeline log — the developer does not need to log into ArgoCD or `kubectl` to find it.

The response is a stream of JSON lines, each containing a `result.content` field with the actual log text. The function parses each line and prints the content, falling back to raw output if JSON parsing fails.

#### `run-sync` — The Full Orchestration

```bash
python argo.py run-sync --app-name prefect-deploy-adjust-stg --revision abc123
```

This is the command used by all pipeline steps. It chains the four operations above into a single blocking call with sensible defaults:

```mermaid
sequenceDiagram
    participant ADO as ADO Pipeline Step
    participant Script as argo.py
    participant API as ArgoCD REST API
    participant K8s as Kubernetes (target cluster)

    ADO->>Script: run-sync --app-name X --revision R
    Script->>API: GET /applications/X (check idle)
    API-->>Script: operationState.phase

    alt App already syncing
        loop Poll until idle (120s timeout)
            Script->>API: GET /applications/X
            API-->>Script: phase
        end
    end

    Script->>Script: Record prev startedAt
    Script->>API: POST /applications/X/sync (revision=R, force=true, prune=true)
    API-->>Script: 200 OK
    API->>K8s: Delete old Job, apply new Job manifest

    loop Phase 1: wait for new operation (900s timeout)
        Script->>API: GET /applications/X
        API-->>Script: startedAt (must differ from prev)
    end

    loop Phase 2: wait for Synced (900s timeout)
        Script->>API: GET /applications/X
        API-->>Script: sync=Synced, health=Healthy
    end

    loop Wait for Job completion (1800s timeout)
        Script->>API: GET /applications/X/resource-tree
        API-->>Script: Job status (succeeded/failed/active)
    end

    Script->>API: GET /applications/X/logs
    API-->>Script: Pod log stream
    Script->>ADO: Print logs to pipeline output
```

The `run-sync` function begins by calling `_wait_for_idle`, which checks whether the Application already has a sync operation in progress. This can happen when two pipeline steps attempt to sync the same Application concurrently (e.g. a retry racing with a previous attempt). If the Application is busy, the script polls every 10 seconds for up to 120 seconds until the in-flight operation finishes. This prevents the sync trigger from being rejected by ArgoCD with a "another operation is in progress" error.

Once the Application is idle, `run-sync` captures the current `operationState.startedAt` timestamp and then calls `trigger_sync` with `force=True` and `prune=True`. The force flag ensures the Job is recreated (as described above), and the prune flag allows ArgoCD to clean up any orphaned resources. It then passes the captured timestamp to `wait_for_sync` so the two-phase polling can correctly distinguish the new operation from the previous one.

After the sync completes, `wait_for_job` takes over and polls until the Kubernetes Job reaches a terminal state. Finally, `fetch_pod_logs` streams the container output back to the pipeline.

If any step fails — the Application is not found, the sync times out, the Job fails, or an HTTP call returns an error — the script calls `sys.exit(1)`, which causes the ADO pipeline step to fail. Depending on the `retryCountOnTaskFailure` configuration, Azure Pipelines may retry the entire step.

### How `argo.py` Connects to the ArgoCD Applications

The key insight is that `argo.py` does not know or care what the ArgoCD Application actually *does*. It treats every Application the same way: sync it, wait for it, check the Job, print the logs. The *specifics* of each runner — which Helm chart it uses, what command the container runs, which ConfigMap it mounts — are all defined in the **ArgoCD ApplicationSets** (see [ArgoCD ApplicationSets](#argocd-applicationsets) above).

This separation of concerns means:

- The **ApplicationSets** define *what* gets deployed and *where* (Helm chart, values, namespace, cluster)
- The **ADO pipeline** defines *when* and *in what order* (job dependencies, matrix strategy, stage gates)
- The **`argo.py` script** handles the *how* (API calls, polling, log streaming)

When the ADO pipeline calls `argo.py run-sync --app-name prefect-blocks-adjust-stg --revision abc123`, it is relying on the fact that an ArgoCD Application with that exact name exists — created automatically by the ApplicationSet's template. The ApplicationSet's Matrix Generator (combining the environment list with the Git directory discovery) ensures that for every connector directory under `prefect/connectors/`, a set of Applications is generated with predictable, convention-based names. The pipeline constructs these names using the same convention:

```bash
# In the ADO pipeline step:
APP="prefect-blocks-$(echo "$(connector_name)" | tr '_' '-')-$(PREFECT_ENVIRONMENT)"
python .azure-pipelines/scripts/argo.py run-sync --app-name "$APP" --revision "$REVISION"
```

The `connector_name` comes from the pipeline's matrix (the output of `detect_connector_changes.py` or `list_connector_prefect_files.py`), and `PREFECT_ENVIRONMENT` is a pipeline variable (`stg` or `prd`). Underscores are replaced with dashes to match the ApplicationSet's naming template (`{{ .path.basename | replace "_" "-" }}`).

For PR pipelines, the naming includes the PR ID:

```bash
APP="prefect-blocks-$(echo "$(connector_name)" | tr '_' '-')-$(PR_ID)-$(PREFECT_ENVIRONMENT)"
```

This convention-over-configuration approach means that adding a new connector requires no changes to the ArgoCD configuration or the pipeline scripts. As soon as a new directory appears under `prefect/connectors/`, the Git Generator in the ApplicationSet discovers it, creates the corresponding Applications, and the pipeline's matrix strategy picks it up — everything connects automatically through naming conventions.

### Execution Order

The runners must execute in a specific order because they have dependencies:

```mermaid
graph TD
    GB["Global Blocks Runner<br/>(shared secrets)"]
    CB["Connector Blocks Runner<br/>(connector secrets)"]
    DR["Deploy Runner<br/>(prefect deploy)"]
    TR["Test Runner<br/>(trigger test flows)"]

    GB --> CB
    CB --> DR
    DR --> TR

    style GB fill:#FF9800,color:#fff
    style CB fill:#FF9800,color:#fff
    style DR fill:#4CAF50,color:#fff
    style TR fill:#2196F3,color:#fff
```

1. **Global Blocks** — must run first so infrastructure credentials (Docker registries) are available
2. **Connector Blocks** — registers connector-specific secrets (Snowflake credentials, API keys)
3. **Deploy** — runs `prefect deploy`, which may build and push Docker images (needs registry credentials from step 1)
4. **Test** — triggers test flow runs (needs deployments from step 3 and secrets from steps 1+2)

This order is enforced by the ADO pipeline job dependencies and step sequencing, not by ArgoCD sync waves.

!!! note "Sync waves"
    The Helm charts use `argocd.argoproj.io/sync-wave` annotations, but the primary ordering is controlled by the ADO pipeline. ArgoCD sync waves only matter within a single app (e.g. ensuring a ConfigMap is created before the Job that mounts it).

## Developer Checklist: New Connector

When creating a new connector, the following files are required for the Argo runner mechanism to work:

- [x] **`kustomization.yaml`** — generates the ConfigMap with all connector files. See [Connector Structure](../principles/connector_structure.md#kustomizationyaml).
- [x] **`blocks.py`** — registers connector-specific secrets in Prefect. See [Connector Structure](../principles/connector_structure.md#blockspy).
- [x] **`prefect.yaml`** — defines all deployments (`*_qa`, `*_prod`, `test_*`). See [Orchestration](../principles/orchestration.md).
- [x] **`Dockerfile`** — builds the connector's runtime image. See [Connector Structure](../principles/connector_structure.md#dockerfile).

### `kustomization.yaml` Requirements

The ConfigMap name must follow the pattern `{connector-name-with-dashes}-connector`:

```yaml
apiVersion: kustomize.config.k8s.io/v1beta1
kind: Kustomization

configMapGenerator:
  - name: my-new-connector-connector  # underscores → dashes
    options:
      disableNameSuffixHash: true
    files:
      - __init__.py
      - blocks.py
      - config.py
      - Dockerfile
      - main.py
      - prefect.yaml
      # Include ALL files your connector needs
```

!!! warning "Every source file must be listed"
    If you add a new file to your connector (e.g. `utils.py`, `schema.py`, `models.py`), you **must** also add it to the `files` list in `kustomization.yaml`. Otherwise the file will not be available inside the runner pod and the deployment will fail.

### Secrets in `blocks.py`

The `deploy_blocks.py` runner script uses **AST parsing** to automatically discover which environment variables your `blocks.py` needs. It then fetches them from **GCP Secret Manager** using a naming convention:

| Python env var | Secret Manager name |
|---|---|
| `SNOWFLAKE_PRIVATE_KEY` | `snowflake-private-key` |
| `MY_CONNECTOR_API_TOKEN` | `my-connector-api-token` |

The conversion rule: uppercase with underscores → lowercase with dashes (kebab-case). For a detailed explanation of the naming convention, `read_secret`, `decode_secret`, and what to do when adding new entries, see [The Secret Manager Module](#the-secret-manager-module-secret_managerpy) and [What Developers Must Do When Adding Secrets](#what-developers-must-do-when-adding-secrets).

!!! tip "No ADO variable groups needed"
    Unlike the previous mechanism, you no longer need to add secrets to Azure DevOps variable groups. All secrets are stored in **GCP Secret Manager** and fetched automatically by the runner.

### Running `deploy_blocks.py` Locally

When you run `deploy_blocks.py` on your local machine, it operates in **development mode** and does **not** connect to GCP Secret Manager at all. Instead, the script prompts you for each required credential interactively (or loads them from a `.env` file). The values you provide are stored as environment variables in the current process — and can be saved to a `.env` file so you never have to enter them again.

This means you do **not** need GCP access, a service account key, or any cloud authentication to test blocks locally. You only need the actual secret values (which you can copy from Secret Manager via the GCP console or obtain from a colleague).

#### How Development Mode Is Detected

The script calls `is_development_environment()`, which inspects the `PREFECT_API_URL` setting:

- Returns **`True`** (development) if `PREFECT_API_URL` is unset, empty, contains `localhost`, or contains `prefect-dev`
- Returns **`False`** (production) for any other URL (including `prefect-stg` and `prefect-prd`)

The check is based solely on the Prefect API URL — it does **not** depend on whether `--key-file` was passed.

#### Prerequisites

Before running locally, ensure:

1. **A Prefect server is running** — either start one locally with `prefect server start` or point to an existing dev instance
2. **`PREFECT_API_URL` is configured** — e.g. `http://localhost:4200/api` for a local server
3. **`questionary` is installed** — `pip install questionary` (used for the interactive prompt menu)

#### First Run: Interactive Setup

On the first run, the script AST-parses `blocks.py`, determines which environment variables are missing, and presents an interactive menu:

```bash
python prefect/deploy_blocks.py --blocks-path prefect/connectors/adjust/blocks.py
```

```
DEVELOPMENT MODE - Environment variable setup
================================================================
Found 3 missing environment variables.

How would you like to proceed?
> Set variables interactively (recommended for first-time setup)
  Load from .env file
  Show list and exit (I'll set them manually)
```

The three options:

1. **Set variables interactively** — The script prompts for each variable one by one. Each prompt shows the corresponding Secret Manager name as a hint (e.g. `(Secret Manager name: adjust-api-token)`), so you know exactly which secret to look up in the GCP console:
    ```
    [1/3] ADJUST_API_TOKEN:
    (Secret Manager name: adjust-api-token)
    > abc123...
    ```
    After entering all values, the script asks whether to save them to a `.env` file for future use.

2. **Load from `.env` file** — Reads a `.env` file from the current working directory. The file follows the standard `KEY=VALUE` format (lines starting with `#` are treated as comments). If variables are still missing after loading, the script exits with an error listing what is needed.

3. **Show list and exit** — Prints a numbered list of all required variables and exits. Useful if you prefer to set them manually via `export` statements or a `.env` file.

#### Reusing Credentials: The `.env` File

After the interactive setup saves your values to `.env`, subsequent runs can reuse them without any prompts:

```bash
# Load the saved variables into your shell
source .env

# Run again — the script detects all variables are already set and skips prompts
python prefect/deploy_blocks.py --blocks-path prefect/connectors/adjust/blocks.py
```

The `.env` file follows the standard `KEY=VALUE` format:

```bash
# Saved by deploy_blocks.py
ADJUST_API_TOKEN=abc123
SNOWFLAKE_PRIVATE_KEY=LS0tLS1CRUdJTi...
SNOWFLAKE_PRIVATE_KEY_PASSPHRASE=mypassphrase
```

Key behaviours:

- The script checks `os.environ` for each variable **before** prompting — already-set variables are silently skipped
- Shared variables (e.g. `SNOWFLAKE_PRIVATE_KEY`) entered for one connector are automatically reused when you run another connector that needs the same variable, as long as the `.env` is sourced
- Values persist across terminal sessions as long as you `source .env` at the start

!!! warning "Never commit `.env` files"
    The `.env` file contains real secret values. Ensure your `.gitignore` excludes it (the repository already includes `.env` in `.gitignore`).

#### Example: Full Local Workflow

```bash
# 1. Start a local Prefect server (in a separate terminal)
prefect server start

# 2. First run — interactive prompts
python prefect/deploy_blocks.py --blocks-path prefect/connectors/adjust/blocks.py
# → Script detects PREFECT_API_URL=http://localhost:4200/api → development mode
# → AST finds: ADJUST_API_TOKEN, SNOWFLAKE_PRIVATE_KEY, SNOWFLAKE_PRIVATE_KEY_PASSPHRASE
# → Prompts for each value
# → Asks "Save to .env?" → Yes
# → Executes blocks.py → blocks registered in local Prefect

# 3. Subsequent runs — reuse saved credentials
source .env
python prefect/deploy_blocks.py --blocks-path prefect/connectors/adjust/blocks.py
# → All variables already set → no prompts → blocks registered directly

# 4. Running a different connector that shares Snowflake credentials
python prefect/deploy_blocks.py --blocks-path prefect/connectors/funnel/blocks.py
# → SNOWFLAKE_* variables already set from .env
# → Only prompts for funnel-specific variables (if any)
```

#### Development Mode vs Production Mode

| Aspect | Development (local) | Production (K8s runner) |
|---|---|---|
| Detection | `PREFECT_API_URL` unset / localhost / prefect-dev | Any other URL (prefect-stg, prefect-prd) |
| Secret source | Developer provides (interactive prompts or `.env` file) | GCP Secret Manager via `--key-file` |
| GCP authentication | Not required | SA key (`gcp-reader-sa`) mounted by Job |
| Persistence | `.env` file saved in working directory | None — ephemeral pod, secrets fetched fresh each sync |
| Reuse across runs | `source .env` before next run | Not applicable |

#### Additional Local Verification

Beyond running `deploy_blocks.py`, you can also verify other runner components locally:

- **Validate `kustomization.yaml`**: Run `kustomize build prefect/connectors/my_connector/` and check the generated ConfigMap contains all expected files
- **Test deployment**: Run `prefect deploy -n "test_*" --prefect-file prefect/connectors/my_connector/prefect.yaml` against your local Prefect server to verify flow deployment independently of blocks

## Troubleshooting

### Connector Not Deploying

| Symptom | Cause | Fix |
|---|---|---|
| Connector skipped in pipeline | Missing `kustomization.yaml` or `blocks.py` | Add the file and include it in the kustomization |
| ArgoCD app not found | Connector directory not yet on `main` (for CI/CD) or PR branch (for PR checks) | Push your changes; the ArgoCD Git Generator discovers connectors automatically |
| ConfigMap mount error | File listed in `kustomization.yaml` doesn't exist | Ensure all listed files exist in the connector directory |
| Job fails with import error | Missing file in `kustomization.yaml` | Add the file to the `files` list |

### ArgoCD Sync Issues

| Symptom | Cause | Fix |
|---|---|---|
| `Application not found` | PR ApplicationSet hasn't picked up the PR yet | Wait ~30 seconds for ArgoCD to poll; check that PR is open |
| `Sync failed: ComparisonError` | Invalid Helm values or template error | Check the ArgoCD UI for detailed error messages |
| Job stuck in `Running` | Long-running `prefect deploy` (image build) | Check pod logs via `kubectl logs` or ArgoCD UI; increase timeout if legitimate |
| Sync succeeds but Job fails | Script error inside the runner | Check ArgoCD pod logs; the ADO pipeline prints these automatically |

### Secret Manager Issues

| Symptom | Cause | Fix |
|---|---|---|
| `SecretNotFound` | Secret doesn't exist in GCP Secret Manager | Create the secret with the kebab-case name |
| `PermissionDenied` | Service account lacks access | Grant `secretmanager.secretAccessor` role to the reader SA |
| Wrong secret value | Secret exists but has wrong content | Update the secret version in GCP Secret Manager |
