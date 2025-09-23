# Introduction
This repository contains all the code and files that are part of the dbt and prefect refactoring project. dbt is your modern data stack’s component that takes care of the **T** in **ETL / ELT.**

It allows you to easily create data transformations using SQL `SELECT` queries, and offers a large number of additional features to make your life easier. Examples include the ability to create macros for recurring transformations and functions, definitions of tests for your data and tables, or automated documentation of your data warehouse objects.

<br />

<div id="table-of-contents"></div>

# Table of contents / Quickstart

- [Introduction](#introduction)
- [Table of contents / Quickstart](#table-of-contents--quickstart)
- [Installing dbt on your machine](#installing-dbt-on-your-machine)
  - [MacOS](#macos)
  - [Windows](#windows)
    - [Installing Python](#installing-python)
  - [Setting up the dbt repository and virtual environment](#setting-up-the-dbt-repository-and-virtual-environment)
- [Configuring and testing your dbt installation](#configuring-and-testing-your-dbt-installation)
  - [Setting up your dbt profiles.yml](#setting-up-your-dbt-profilesyml)
  - [Testing your configuration](#testing-your-configuration)

<br />


<div id="installing-dbt-on-your-machine"></div>

# Installing dbt on your machine

Completely independent of the actual production setup, we will require a local installation of dbt that allows us to test the models we create ahead of deploying them to our production environment.

## MacOS
<span style="color:red">TODO: Add installation instructions for MacOS.</span>

<br />

## Windows
### Installing Python
If you already have Python and the Python *virtualenv* module installed, you can skip this section.

1. Download Python 3.8.10 from [python.org](https://www.python.org/downloads/release/python-3810/) and install it. Make sure to check “*Add Python 3.8 to PATH”* as illustrated below:
    - Note: dbt does not necessarily have to be compatible with the latest Python version, which is why Python 3.8.10 is also mentioned here. The currently supported versions can be found in the dbt documentation (https://docs.getdbt.com/docs/get-started/pip-install).<br/><br/>


    ![Add to PATH](./assets/add_to_path.png)

2. Restart your computer.

3. Check that the installation correctly added Python to your PATH by opening a terminal (Win+R → `cmd`), entering `python` and pressing Enter. The response should look similar to the screenshot below. You can close the terminal afterwards. In case the command `python` is not recognized, you will need to add Python to your PATH manually (see [Google](https://www.google.com/search?q=add+Python+to+path+windows&oq=add+Python+to+path+windows) for tips).

    ![Python successfully activated](./assets/python_success.png)

4. Quit Python in the terminal by typing `quit()` and pressing Enter. Keep the terminal open, as we’re going to need it for the next step.

5. Install the Python module *virtualenv* by typing `pip install virtualenv` and pressing Enter - we will use it to generate an individual Virtual Environment for our dbt Repository.

Python and all required modules are now installed. On to the next step.

<br />

[table of contents / back to top](#table-of-contents)
<div id="setting-up-the-dbt-repository-and-virtual-environment"></div>

## Setting up the dbt repository and virtual environment
Here we will clone the repository to our local machine, set up a dedicated virtual environment for it, and install the specific modules we require to work with dbt.

1. Clone the dbt repository to your local machine (either via command line, via Visual Studio Code or via GIT GUI)
    - using CLI
        1. Open a terminal.
        2. Change to the path where you want to store the directory locally via
            - `cd path\to\target\directory`
        3. Clone the remote repository to your local machine via
            - `git clone https://dglecom@dev.azure.com/dglecom/DataHub/_git/Dbt`
    - using Visual Studio Code
        1. Menu "Source Control"
        2. Button "Clone Repository"
        3. If necessary login
        4. Provide repository URL
        5. Select or create the local directory where you want to store the project
    - using git gui
        1. Provide "Source Location"
        2. Provide "Target Directory"
        3. Button "Clone"

2. Open a terminal and navigate to the repository root folder (e.g. `C:\Coding\GitHub\client-dbt-poc`)

3. Create a virtual environment for the repository by typing `virtualenv venv` in the terminal and pressing Enter. This should create a new folder with the name `venv` inside of your repository.

4. **Remember the following command, as you will need to activate the virtual environment every time you want to execute files from within this repository!**
Activate your virtual environment by typing `venv\Scripts\activate` and pressing Enter. Your terminal should indicate that the virtual environment is active by displaying a `(venv)` infront of the working directory as follows (note that the name of your virtual environment can be different from the screenshot):

    ![Activated venv](./assets/activated_venv.png)

5. Once the virtual environment is active, we can install the modules and requirements that our project needs. We can do this by entering `pip install -r requirements.txt` in the terminal and pressing Enter. This will make use of the `requirements.txt` file and will install all Python modules that are listed within it.

6. Run `dbt deps` in order to install all the packages in use (fyi, these are configured in the packages.yml)
    - Run `dbt run --select elementary` in order to install the elementary package which we use for logging/monitoring/control mechanisms.

7. Check that the installation was successful by running the command `dbt` inside your terminal window. You should see a list of available commands if everything was installed correctly.

<br />

[table of contents / back to top](#table-of-contents)
<div id="configuring-and-testing-your-dbt-installation"></div>

# Configuring and testing your dbt installation
Before we can actually use dbt to run our SQL models, we need to complete configuring our installation, as dbt will require credentials to log in to your data warehouse.

## Setting up your dbt profiles.yml
To prevent accidentally pushing your credentials to the repository, the file which will hold your username and password will be stored outside of the repository folder.

1. Navigate to your user's home folder (typically `C:\Users\<username>`) and create a new folder with the name `.dbt` - note that folders with a `.` in front are hidden by default, so you might need to enable [showing hidden files and folders](https://support.microsoft.com/en-us/windows/view-hidden-files-and-folders-in-windows-97fbc472-c603-9d90-91d0-1166d1d9f4b5)
2. Inside of the `.dbt` folder, create a new file called `profiles.yml`. Copy and paste the following template to the file and adjust the schema to your initials.
    ```
    douglas_datahub:
      target: dev
      outputs:
        dev:
            account: ub50861.west-europe.azure
            authenticator: snowflake
            database: DL_DEV_DBT
            fetch_size: 1
            password: "{{ env_var('DBT_PASSWORD') }}"
            poll_frequency_s: 1
            role: DEV_TST_DBT
            schema: CRM
            threads: 4
            type: snowflake
            user: "{{ env_var('DBT_USER') }}"
            warehouse: DEV_TST_DBT
    ```
3. Create the environment / system variables DBT_USER and DBT_PASSWORD by using your credentials. Make sure to fill in your initial password you set for snowflake and not your AD password.

    ![Add to PATH](./assets/env_var_profile.png)

<br />

## Testing your configuration
As a last step, we will test whether the configuration is successfully picked up by dbt.

1. Open a Terminal window within the repository folder that you have cloned earlier
2. Make sure that your virtual environment is activated - if it is not, enter `venv\Scripts\activate` to activate it
3. Run the command `dbt debug`. The output should indicate that your configuration is OK:

![dbt debug successful](./assets/dbt_debug.png)

Note that your "connection" details will differ from the ones shown in the screenshot above.

Installation of everything that we need to start developing is now complete.