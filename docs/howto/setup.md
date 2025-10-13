# Development environment setup

!!! info "Migration to `uv` for Python Environment and Package Management"

    We have migrated our Python environment and package management to :simple-uv: [`uv`](https://astral.sh/uv/) from Astral which emerges to get the *defacto* standard for Python installations. `uv` provides a modern, fast, and deterministic way to manage dependencies, replacing tools like `pip`, `virtualenv`, and `pip-tools`.

    The key reasons for this migration include:

    * 🚀 **Faster dependency resolution and installation** – especially for our :simple-docker: *dockerized* workflows
    * 🔒 **Deterministic environments** with `uv`'s lockfile mechanism
    * ⚡ **Lightweight and minimal overhead**, reducing dependency complexity
    * ✅ **Easier onboarding** for new users with with `pyproject.toml`

    This is **not** intended to be a full blown guide to `uv`. It is expected that you do your own research. A in-depth guide to get started with `uv` can be found **[here](https://www.saaspegasus.com/guides/uv-deep-dive/#advanced-usage)**.

### 1. Installing [`uv`](https://astral.sh/uv/)
=== "macOS and Linux"

    Use `curl` to download the script and execute it with `sh`:

    ```console
    $ curl -LsSf https://astral.sh/uv/install.sh | sh
    ```

    If your system doesn't have `curl`, you can use `wget`:

    ```console
    $ wget -qO- https://astral.sh/uv/install.sh | sh
    ```

    Request a specific version by including it in the URL:

    ```console
    $ curl -LsSf https://astral.sh/uv/0.6.4/install.sh | sh
    ```

=== "Windows"

    Use `irm` to download the script and execute it with `iex`:

    ```console
    $ powershell -ExecutionPolicy ByPass -c "irm https://astral.sh/uv/install.ps1 | iex"
    ```

    Changing the [execution policy](https://learn.microsoft.com/en-us/powershell/module/microsoft.powershell.core/about/about_execution_policies?view=powershell-7.4#powershell-execution-policies) allows running a script from the internet.

    Request a specific version by including it in the URL:

    ```console
    $ powershell -ExecutionPolicy ByPass -c "irm https://astral.sh/uv/0.6.4/install.ps1 | iex"
    ```

For more information see official [**Installation Methods**](https://docs.astral.sh/uv/getting-started/installation/) from `uv` documentation.

After installing uv, you can check that uv is available by running the `uv` command:

```console
$ uv
An extremely fast Python package manager.

Usage: uv [OPTIONS] <COMMAND>

...
```

You should see a help menu listing the available commands.

### 2. Setting up the `PENG-data-ingest-framework` repository

Clone the **:simple-dbt: data build tool** `PENG-data-ingest-framework` repository from our [**:material-source-repository: Azure Repos** `PENG-data-ingest-framework`](https://dglecom@dev.azure.com/dglecom/DataHub/_git/PENG-data-ingest-framework). You can do it using the CLI, :material-microsoft-visual-studio-code: Visual Studio Code or :simple-git: Git GUI.

1. Ensure you have :simple-git: Git installed on your machine. You can check by running:

```bash
git --version
```
If not installed, download and install Git from [git-scm.com](https://git-scm.com).

2. Make sure you have access to the [**:material-source-repository: Azure Repos** `PENG-data-ingest-framework`](https://dglecom@dev.azure.com/dglecom/DataHub/_git/PENG-data-ingest-framework) repository with the appropriate permissions.

3. Go to **Azure DevOps** → Click on your profile picture (top right) → **Personal access tokens**. Click **New Token**, select the necessary scopes (e.g., `Code (Read)`), and generate the token.

4. Copy the Clone URL. Navigate to the repository in Azure DevOps. Click **Clone** → Select `HTTPS` → Copy the URL.

5. Clone the Repository: Run the following command, replacing `<your-token>`:

```bash
git clone https://<your-token>@dev.azure.com/dglecom/DataHub/_git/PENG-data-ingest-framework
```

!!! tip "If prompted for a password, use your PAT instead of your regular password."


### 3. Synchronizing environment

After cloning our repository to your desired location, navigate into the directory (e.g. using `cd /path/to/directory`) and run:

```bash
uv sync --only-dev
```
With a single command this  will:

* Find or download an appropriate Python version to use – see `requires-python` key in `pyproject.toml` for our current version.

    !!! warning "Let `uv` manage your **:simple-python: Python** installation."

        If **Python** is already installed on your system, `uv` will detect and use it without configuration. However, uv can also install and manage Python versions – and you should **definitely let uv manage your Python installation**.

        `uv` automatically installs missing Python versions as needed (see `requires-python` in `pyproject.toml`) — you don't need to install Python to get started.

        You can use `uv python find` to see already available Python installations on your system and – at best – delete them using `uv python uninstall [VERSION]` ([_docs_](https://docs.astral.sh/uv/guides/install-python/)).

* Create and set up your environment in the `.venv` folder.
* Build your complete dependency list for development purposes and write to your `uv.lock` file – see dependency group `dev` in `pyproject.toml`.
* Sync your project dependencies into your virtual environment.
* You might need to activate your virtual environment using `source .venv/bin/activate` (:simple-macos:) or `.venv\Scripts\activate` (:material-microsoft-windows:). **Beware**: Your machine might be restricted to execute scripts. Please ask IT department for appropriate privileges.

### 4. Create environment variable

Create environment variables with the names `TITAN_VAR_aws_access_key_id` and `TITAN_VAR_aws_secret_access_key`:

=== "macOS and Linux"
    ```bash
    export TITAN_VAR_aws_access_key_id='aws_access_key_id'
    export TITAN_VAR_aws_secret_access_key='aws_secret_access_key'
    ```

=== "Windows"
    ```powershell
    $env:TITAN_VAR_aws_access_key_id = "aws_access_key_id"
    $env:TITAN_VAR_aws_secret_access_key = "aws_secret_access_key"
    ```

The values can be requested from the internal team.

!!! info "Why do we actually need these variables?"

    These variables are used to establishe a Snowflake infrastructure for Adtriba data integration, including new external S3 stages for import/export.
