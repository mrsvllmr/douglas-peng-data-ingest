Welcome to team Datahub@Douglas. We are delighted that you are here!

## First steps

To begin with you need two things:

1. **Douglas user account** (xxxx@douglas.de)  
   This will be given to you on your first day.
2. **Laptop admin user** (adm.xxxx@douglas.de)  
   You will probably have to request it using this [link](https://eur04.safelinks.protection.outlook.com/?url=https%3A%2F%2Fforms.office.com%2FPages%2FResponsePage.aspx%3Fid%3DgBAdZlMDFkSlaPhfLU8v9W5zOpJ8uXpGpa8zqLrs-JhUOUFaQ0czODNRR1RKN0JMUk0xV0tPMU5SOC4u&data=05%7C02%7Ca.melemenis%40douglas.de%7C21db764a06464235c7c008dc01689a58%7C661d108003534416a568f85f2d4f2ff5%7C1%7C0%7C638386795979385499%7CUnknown%7CTWFpbGZsb3d8eyJWIjoiMC4wLjAwMDAiLCJQIjoiV2luMzIiLCJBTiI6Ik1haWwiLCJXVCI6Mn0%3D%7C3000%7C%7C%7C&sdata=0SBWd2DP3ZPiCfZIbjBvOLLA9PDnC06strrNhUIhgHo%3D&reserved=0). Mention one of your colleagues as a reference.

## Needed software

You can install the required software, if it is not already available, using the download link or from the app “Software Center” on your laptop.

1. [**Slack**](https://app.slack.com/)  
   You will receive an email invitation from your team lead.  
   Slack Channel: dglecom.slack.com  
   You will be invited to some channels but others you will have to add yourself:

   - \#dgl-ep-incident
   - \#douglas-datahub
   - \#douglas-sled
   - \#douglas-snowflake
   - \#epr-fr-infrastructure-performance-monitoring
   - \#jf_architecture_gremium
   - \#prefect-notifications-prd
   - \#service-ops
   - \#team_datahub_int_ext
   - \#datahub-jira-notification
   - \#general
   - \#random
   - \#team_datahub_int

2. [**Git**](https://gitforwindows.org/)
3. [**Notepad++**](https://notepad-plus-plus.org/downloads/)
4. [**Visual Studio Code**](https://visualstudio.microsoft.com/de/downloads/)
5. [**Powershell**](https://github.com/PowerShell/PowerShell/releases)
6. [**Python** ](https://www.python.org/downloads/)
7. [**Snowsql**](https://developers.snowflake.com/snowsql/) and [Snowsql documentation](https://docs.snowflake.com/en/user-guide/snowsql-install-config) (not immediately needed)
8. **Pycharm** (license and links provided from Jetbrain per email)

### Setting up Git with SSH

1. Open the terminal (can be done with [**Git Bash**](https://git-scm.com/downloads/win) on Windows) and create the keys with: **ssh-keygen -t rsa -b 4096 -C douglas**
2. View the public key with **cat /home/(YOUR PC NAME)/.ssh/id_rsa.pub** (on Windows use **notepad C:\Users\YOURNAME\.ssh\id_rsa.pub**)
3. **Copy** the key (it should and _has_ to start with ssh-rsa)
4. Go to [**DevOps**](https://eur04.safelinks.protection.outlook.com/?url=https%3A%2F%2Fdev.azure.com%2Fdglecom%2FDataHub%2F&data=05%7C02%7Ca.melemenis%40douglas.de%7C4a386d063c6b4b2f8adc08dc0606a6d4%7C661d108003534416a568f85f2d4f2ff5%7C1%7C0%7C638391872839894950%7CUnknown%7CTWFpbGZsb3d8eyJWIjoiMC4wLjAwMDAiLCJQIjoiV2luMzIiLCJBTiI6Ik1haWwiLCJXVCI6Mn0%3D%7C3000%7C%7C%7C&sdata=hMRBnuNIcpjHr1VJhxzsdO5URycc4N4Zdrth4qsIoK0%3D&reserved=0) and in the upper right corner go to "User settings" and then "SSH public keys"
5. Add the SSH key by pasting your public key from the clipboard
6. Go to the repository you want to clone and press clone in the upper right corner -> SSH -> copy the link
7. Open the terminal, navigate to your target folder and then enter **git clone (SSH link that you copied)**

### dbt Setup Guide in VS Code

#### ⚠️ Prerequisites

Make sure the following are installed before starting: <br>

- Python : Please refer to this [file](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=%2Fpyproject.toml&_a=contents&version=GBqa) to download the Python version we are currently working with.
- Visual Studio Code (VS Code)

#### Steps

- **Clone the [repository](https://dev.azure.com/dglecom/DataHub/_git/Dbt)** to your local machine using Git
- **Install the Power User for dbt extension** in VS Code. It helps streamline common dbt tasks directly within your development workflow.
  ![](assets/dbt_extension.png)
- Open the integrated terminal in VS Code and navigate to your dbt project directory in order to **install uv Package Manager**

```
pip install uv
```

- **Set up Virtual Environment with uv**

```
uv venv .venv
.venv\Scripts\activate.ps1    # activate it
uv sync                       # Install Dependencies
uv pip list                   # Check installed packages
```

- **Configure PowerShell Execution Policy :** Open PowerShell as Administrator and run the following command (Windows):

```
Set-ExecutionPolicy -ExecutionPolicy Bypass -Scope CurrentUser -Force
```

- **Create dbt Profiles Directory**

Create the `.dbt` directory in your user folder: **C:\Users\your.user\.dbt**

Inside that folder, create a file named: **profiles.yml**

This file will contain your dbt connection profile.

```yaml
config: {}
douglas_datahub:
  outputs:
    dev:
      type: snowflake
      account: ub50861.west-europe.azure
      user: "{{ env_var('DBT_USER') }}"
      query_tag: DBT_YOURUSER # "DBT_" + FIRST LETTER OF THE FIRST NAME + LAST NAME
      retry_on_database_errors: true
      authenticator: externalbrowser
      role: F_DEVELOPER_NO
      database: DEVELOPMENT
      warehouse: DEVELOPMENT
      schema: DBT_YOURUSER # "DBT_" + FIRST LETTER OF THE FIRST NAME + LAST NAME
      threads: 4
      client_session_keep_alive: True
      fetch_size: 1
      poll_frequency_s: 1
  target: dev
```

- **Add Environment Variables :**
  Use your admin user to add the necessary environment variables if required: - `DBT_USER` **Value:** your email address <br> - `DBT_ENV_SECRET_PERSONAL_ACCESS_TOKEN` **Value:** fpswimvuy7auglisaomufppfnhgfree3h3bvapcikni63lbzofxa

- **Install dbt Dependencies**
  Open a new terminal, activate your virtual environment, then run:

```
dbt deps
```

- **Configure VS Code:** To temporarily disable the dbt extension, go to your extensions in VS Code and disable it. Restart VS Code after disabling.
  If dbt is still not recognized, try the next troubleshooting steps: use **Cmd + Shift + P (or Ctrl + Shift + P on Windows)** and search for **"Python: Select Interpreter"**.
  ![](assets/python_interpreter.png)

- **Test dbt Connection**

```
dbt debug
```

✅ Make sure there are no errors in the output.

- **Re-enable dbt Extension** - Reinstall or re-enable the dbt extension in VS Code. - Open an SQL file from the models/ folder. - Go to the Lineage tab to test integration.

![](assets/lineage.png)

For additional information, click [this link](https://docs.getdbt.com/docs/core/connect-data-platform/connection-profiles).

## Websites/ Tools

Access will be needed for the following sites. Please confirm the access and if it is missing, inform your team lead.

1.  [**Host the Docs!**](https://gen-docs.pub.az-we.dglecom.net/)
2.  [**JIRA**](https://douglas-group.atlassian.net/jira/your-work)
    - Login using Microsoft login and your Douglas standard email.
3.  [**Confluence**](https://douglas-group.atlassian.net/wiki/home)
4.  [**DevOps**](https://eur04.safelinks.protection.outlook.com/?url=https%3A%2F%2Fdev.azure.com%2Fdglecom%2FDataHub%2F&data=05%7C02%7Ca.melemenis%40douglas.de%7C4a386d063c6b4b2f8adc08dc0606a6d4%7C661d108003534416a568f85f2d4f2ff5%7C1%7C0%7C638391872839894950%7CUnknown%7CTWFpbGZsb3d8eyJWIjoiMC4wLjAwMDAiLCJQIjoiV2luMzIiLCJBTiI6Ik1haWwiLCJXVCI6Mn0%3D%7C3000%7C%7C%7C&sdata=hMRBnuNIcpjHr1VJhxzsdO5URycc4N4Zdrth4qsIoK0%3D&reserved=0)

- Here you can also copy the dbt repo that we use for our developments.

5.  [**MS Loop**](https://loop.cloud.microsoft/p/eyJ3Ijp7InUiOiJodHRwczovL2RvdWdsYXNjbG91ZC5zaGFyZXBvaW50LmNvbS8%2FbmF2PWN6MGxNa1ltWkQxaUlWTkNMVTVMWVZCWlJrVmxaM3BYVlc4eWVHRlRZV2RYZWpKR2RXWkJZVEZOYVhsc1FVRllWMVJLT1RFMVFXdDJkREF3VlVaVU4zbDFWaTAyTjI1UFpsVW1aajB3TVZSWU5VNVdUazFWUVRaRU5GbERUVlV6VGtFeVZUSldVelpCU1VOWVdFUllKbU05Sm1ac2RXbGtQVEUlM0QiLCJyIjpmYWxzZX0sInAiOnsidSI6Imh0dHBzOi8vZG91Z2xhc2Nsb3VkLnNoYXJlcG9pbnQuY29tLzpmbDovci9jb250ZW50c3RvcmFnZS9DU1BfMjk4ZDFmNDgtZDhhMy00NzE0LWEwY2QtNjUyOGRiMTY5MjZhL0RvY3VtZW50JTIwTGlicmFyeS9Mb29wQXBwRGF0YS9VbnRpdGxlZC5sb29wP2Q9dzcwODlmMTBmN2JhMjQ5NjZhNjk0ZjAzZTA1MjY0ZTIyJmNzZj0xJndlYj0xJm5hdj1jejBsTWtaamIyNTBaVzUwYzNSdmNtRm5aU1V5UmtOVFVGOHlPVGhrTVdZME9DMWtPR0V6TFRRM01UUXRZVEJqWkMwMk5USTRaR0l4TmpreU5tRW1aRDFpSVZOQ0xVNUxZVkJaUmtWbFozcFhWVzh5ZUdGVFlXZFhlakpHZFdaQllURk5hWGxzUVVGWVYxUktPVEUxUVd0MmREQXdWVVpVTjNsMVZpMDJOMjVQWmxVbVpqMHdNVlJZTlU1V1RrbFFOa2RGV0VKSlZETk5Xa1V5VGtaSVVVaFpRMU5OVkZKREptTTlKVEpHSm1ac2RXbGtQVEVtWVQxTWIyOXdRWEJ3Sm5BOUpUUXdabXgxYVdSNEpUSkdiRzl2Y0Mxd1lXZGxMV052Ym5SaGFXNWxjaVo0UFNVM1FpVXlNbmNsTWpJbE0wRWxNakpVTUZKVVZVaDRhMkl6Vm01aVIwWjZXVEo0ZG1SWFVYVmpNbWhvWTIxV2QySXliSFZrUXpWcVlqSXhPRmxwUmxSUmFURlBVekpHVVZkVldrWmFWMlEyVmpGV2RrMXVhR2hWTWtadVZqTnZlVkp1Vm0xUlYwVjRWRmRzTldKRlJrSlhSbVJWVTJwcmVFNVZSbkprYmxGM1RVWldSMVpFWkRWa1ZsbDBUbXBrZFZReVdsWm1SRUY0Vmtabk1WUnNXazlVVmxaQ1RtdFJNRmRWVGs1V1ZFNVBVVlJLVmsxc1dsUk9hMFpLVVRGb1dWSkdaeVV6UkNVeU1pVXlReVV5TW1rbE1qSWxNMEVsTWpKak1XUmhOV1UyWkMxbE5HWmpMVFEyTTJRdE9EY3pPQzAzTlRnMk5UazNPRFV3WldFbE1qSWxOMFElM0QiLCJyIjpmYWxzZX0sImkiOnsiaSI6ImMxZGE1ZTZkLWU0ZmMtNDYzZC04NzM4LTc1ODY1OTc4NTBlYSJ9fQ%3D%3D)
6.  [**ATOSS Zeiterfassungssystem**](https://atossess.zalaris.de/SES/ess) (contact pm-hq@douglas.de for problems)
7.  [**Fivetran**](https://fivetran.com/dashboard)
    - An invitation link will be sent per email.
8.  [**Prefect**](http://20.8.105.126:4200/dashboard)
9.  [**SLED**](https://douglas.sled.so/)
10. [**OTS**](https://oauth.douglas.group/oauth2/sign_in?rd=https://ots.douglas.group%2F)
11. [**Snowflake**](https://app.snowflake.com/lkziuig/ub50861/worksheets)
12. [**Pluralsight (learning platform)**](https://app.pluralsight.com/)
13. [**MKDOCS documentation**](https://nice-stone-0c41def03-qa.westeurope.5.azurestaticapps.net/index)
14. [**DEUS**](https://prd-deus.svc.az-we.dglecom.net/) (if needed request for access in Slack channel #deus)

## Training / Reading Material

- Do the Data Privacy Training for new Employees and create an [eLearning account](https://elearning.douglas.de/).
- Read in Hosted Docs about the [Order Lifecycle AVRO](https://gen-docs.svc.dglecom.net/static/docfiles/avro-schema/20250806.1/index.html) (also interesting is [this](https://medium.com/slalom-technology/introduction-to-schema-registry-in-kafka-915ccf06b902)).  
  If you want to learn more, [this](https://developer.confluent.io/what-is-apache-kafka/) is also a good read.
- You also need to be able to understand the data model. For this, you can visit the MKDOCS documentation, or the one in [Confluence](https://douglas-group.atlassian.net/wiki/spaces/DF/pages/41880392/Architecture). Taking a look in Snowflake and [SLED](https://douglas.sled.so/) is also very helpful. Going through the DL Schemas in Snowflake will additionally help with understanding the database and sources.
- Please take a look at the [logical architecture](https://douglas-group.atlassian.net/wiki/spaces/DF/pages/41882430/Logical+Architecture) of the system.
- In our dbt repository, there are 3 md-files that explain the steps in order to install dbt and also explain our development guidelines. This should already be covered in the MKDOCS documentation. In that case, ignore this.

### Depending on your SQL level, we recommend the following:

- [SQL Basics](https://www.sqlzoo.net/wiki/SQL_Tutorial)

### Depending on your Git level, we recommend the following:

- [Learn Git branching](https://learngitbranching.js.org/?locale=de_DE)

### Depending on your dbt level, complete the dbt training:

- [dbt Fundamentals](https://courses.getdbt.com/courses/fundamentals)
- [Jinja, Macros, Packages](https://courses.getdbt.com/courses/jinja-macros-packages)
- [Refactoring SQL for Modularity](https://courses.getdbt.com/courses/refactoring-sql-for-modularity)
- [Analyses and Seeds](https://courses.getdbt.com/courses/analyses-seeds)
- [Advanced Testing](https://courses.getdbt.com/courses/advanced-testing)
- [Advanced Materializations](https://courses.getdbt.com/courses/advanced-materializations)

### Depending on your Snowflake level, complete the trainings:

- [Hands-On Essentials Track - Snowflake](https://learn.snowflake.com/en/pages/hands-on-essentials-track/) (ignore Badge 3 for application building).

## Other tasks

- Share your Outlook calendar with your team members and request access to theirs.
- [Integrate the Confluence calendar to your Outlook](https://douglas-group.atlassian.net/wiki/spaces/DF/calendars) (also add your vacation days)

## Useful links

- [Confluence epic board](https://douglas-group.atlassian.net/jira/software/c/projects/SNFL/boards/1545)
- [eLearning platform](https://douglas.percipio.com/)
- [Offers for employees](https://douglas.mitarbeiterangebote.de/login)
- ["Hier"](https://hier.douglas-informatik.de/) (site with company news and other information)
- [Douglas MySite](https://app2.douglas.group/mysite/)
- [Service Desk](https://douglas-group.atlassian.net/servicedesk/customer/portals)
- [Cleaning service with Persil](https://members.persil-service.de/login)
- [Douglas SharePoint](https://douglascloud.sharepoint.com/)
- [Lunch menu](https://bistro/DefaultDD)
- [Workdate](https://douglas.workdate.com/)
