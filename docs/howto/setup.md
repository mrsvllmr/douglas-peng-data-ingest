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

### 2. Setting up the `dbt` repository

Clone the **:simple-dbt: data build tool** `dbt` repository from our [**:material-source-repository: Azure Repos** `Dbt`](https://dglecom@dev.azure.com/dglecom/DataHub/_git/Dbt). You can do it using the CLI, :material-microsoft-visual-studio-code: Visual Studio Code or :simple-git: Git GUI.

1. Ensure you have :simple-git: Git installed on your machine. You can check by running:

```bash
git --version
```
If not installed, download and install Git from [git-scm.com](https://git-scm.com).

2. Make sure you have access to the [**:material-source-repository: Azure Repos** `Dbt`](https://dglecom@dev.azure.com/dglecom/DataHub/_git/Dbt) repository with the appropriate permissions.

3. Go to **Azure DevOps** → Click on your profile picture (top right) → **Personal access tokens**. Click **New Token**, select the necessary scopes (e.g., `Code (Read)`), and generate the token.

4. Copy the Clone URL. Navigate to the repository in Azure DevOps. Click **Clone** → Select `HTTPS` → Copy the URL.

5. Clone the Repository: Run the following command, replacing `<your-token>`:

```bash
git clone https://<your-token>@dev.azure.com/dglecom/DataHub/_git/Dbt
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

### 4. Setting up your :simple-dbt: `profiles.yml`
To prevent accidentally pushing your credentials to the repository, the `profiles.yml` file which will hold your **PERSONAL** connection information will be stored outside of the repository folder.

1. Navigate to your user's home folder (typically :material-microsoft-windows: `C:\Users\username` or :simple-macos: `~/`) and create a new folder with the name `.dbt` - Note that folders with a `.` in front are hidden by default, so you might need to enable showing hidden files and folders.

2. Inside of the `.dbt` folder, create a new file called `profiles.yml` ([docs](https://www.google.com/search?client=safari&rls=en&q=profiles.yml+dbt&ie=UTF-8&oe=UTF-8)). Copy and paste the following template to the file and adjust the necessary fields (database, schema, role, etc).

``` yaml linenums="1"
config:

douglas_datahub:
  target: dev
  outputs:
    dev:
      type: snowflake
      account: ub50861.west-europe.azure
      authenticator: externalbrowser # (4)
      warehouse: DEVELOPMENT
      role: F_DEVELOPER # (3)
      database: DEVELOPMENT
      schema: DBT_AMELEMENIS # (1)
      query_tag: DBT_AMELEMENIS # (2)
      retry_on_database_errors: true
      threads: 16
      user: a.melemenis@douglas.de
```

1.  ℹ️ Please use the *first letter* of your first name and your *full last name* in **CAPITAL** letters.
2.  ℹ️ Please use the *first letter* of your first name and your *full last name* in **CAPITAL** letters.
3.  ℹ️ Have a look into our [**Role Based Access Control** (_RBAC_)](../devops/rbac.md#functional-roles) setup to understand your privileges with role `F_DEVELOPER`.
4.  We use **SSO authentication** ([_docs_](https://docs.getdbt.com/docs/core/connect-data-platform/snowflake-setup#sso-authentication-1)) to connect your local machine with **:simple-snowflake: Snowflake**.

### 5. Create environment variable

Create an environment variable with the name `DBT_ENV_SECRET_PERSONAL_ACCESS_TOKEN`:

=== "macOS and Linux"
    ```bash
    export DBT_ENV_SECRET_PERSONAL_ACCESS_TOKEN='your_token'
    ```

=== "Windows"
    ```powershell
    $env:DBT_ENV_SECRET_PERSONAL_ACCESS_TOKEN = "your_token"
    ```

This can be generated in **:material-microsoft-azure-devops: Azure DevOps** under your profile in "*Personal access tokens*".

!!! tip "You can use the PAT created in [Step 2](#2-setting-up-the-dbt-repository)."

!!! info "Why do we actually need `DBT_ENV_SECRET_PERSONAL_ACCESS_TOKEN`?"

    We use a :simple-dbt: data build tool (`dbt`) package which is located in [**:material-source-repository: Azure Repos** `dbt-backfill-scd2`](https://dglecom@dev.azure.com/dglecom/DataHub/_git/dbt-backfill-scd2) and defined in `packages.yml` using:

    ```yaml
      - git: "https://{{env_var('DBT_ENV_SECRET_PERSONAL_ACCESS_TOKEN')}}@dev.azure.com/dglecom/DataHub/_git/dbt-backfill-scd2"
        revision: "main"
        warn-unpinned: false
    ```

### 6. Testing your configuration
As a last step, you should test whether the configuration is successfully picked up by :simple-dbt: `dbt`.

Open a Terminal window within the repository folder that you have cloned earlier.

Run the following command in order to install all the packages in use and debug your connection.

``` bash
dbt deps && dbt debug
```

At best the output should indicate that your configuration is OK. ✅

!!! info "🛟 Let us help you!"

    If you encounter any issues during installation you cannot solve on your own, feel free to contact us via **:simple-slack: Slack** or **:material-microsoft-teams: Teams**.

### 💙 Bonus
#### SQLFluff
With [`uv sync`](#3-synchronizing-environment) your also automagically install **SQLFluff**.

**SQLFluff** is a SQL linter and formatter designed to enforce our [**SQL style guide**](../style_guides/sql.md), improve readability, and catch potential errors in SQL scripts.

It supports various SQL dialect like :simple-snowflake: Snowflake, including those used by :simple-dbt: `dbt` (see [_coding standards_](../style_guides/dbt.md)), making it an essential tool for maintaining clean and consistent SQL code.

Our internal rules are defined in root file `.sqlfluff`.

* **🖍️ Lint SQL files** in your dbt project:

        sqlfluff lint path/to/dbt/models/

* **👨‍🔧 Auto-fix linting issues** where possible:

        sqlfluff fix path/to/dbt/models/

* **🔍 Check formatting** without making changes:

        sqlfluff format path/to/dbt/models/