
# Getting started with dbt at Douglas

This file is intended to guide you through the first steps on how to get started working with dbt at Douglas. In case of questions that may still arise during your setup and your first steps with dbt and remain unanswered, please do not hesitate to communicate these issues so that the answers can be added to this document and will help the next colleagues that might join us.

- [Getting started with dbt at Douglas](#getting-started-with-dbt-at-douglas)
  - [dbt - Technical Setup](#dbt---technical-setup)
  - [Project structure](#project-structure)
  - [Project guidelines](#project-guidelines)
  - [dbt - Basics](#dbt---basics)

<br />
<br />

-----------------------------------------------------------------------------------------
-----------------------------------------------------------------------------------------

<br />
<br />

[table of contents / back to top](#top)
<div id="dbt-technical-setup"></div>

## dbt - Technical Setup

The steps to install and setup dbt are already described in the [install_and_config.md](install_and_config.md) file. Please go to the file and through the instructions step by step. After that you are already technically ready to work.

<br />
<br />


[table of contents / back to top](#top)
<div id="project-structure"></div>

## Project structure

After you have successfully installed dbt in step 1, you will now see the project structure in your code editor. The folders and files have the following meaning:

- folder [analyses](analyses)
    - SQL files stored in here will be compiled, but not executed (intended as an aid for analysts)
    - for now not in use
    - for details see https://docs.getdbt.com/docs/build/analyses
- folder dbt_packages
    - modularized code libraries that tackle a specific problem area and can be integrated into dbt projects
    - the folder includes all currently installed packages
    - folder does not get pushed to the remote repository
    - for details see https://docs.getdbt.com/docs/build/packages
- folder [docs](docs)
    - on the one hand includes exemplary screenshots regarding dbt commands, working with packages etc.
    - on the other hand includes all the model/snapshot documentation in the ```database``` subfolder
- folder logs
    - includes the automatically/internally generated logs
    - folder does not get pushed to the remote repository
- folder [macros](macros)
    - contains either overwritten/modified on-board macros or custom macros (which can be used/called in models/snapshots)
- folder [schemas](schemas)
    - contains all schema yml files
    - these files contain the properties of the target models/snapshots (name, description, columns, tests etc.)
- folder [seeds](seeds)
    - seeds are a functionality to upload data from CSV files into your warehouse
    - for now not in use
    - for details see https://docs.getdbt.com/docs/build/seeds
- folder [snapshots](snapshots)
    - dbt snapshots implement SCD type II over mutable source tables
    - this folder contains all the already developed snapshots
    - for details see https://docs.getdbt.com/docs/build/snapshots
- folder [sources](sources)
    - contains all source yml files
    - equivalent to the schema yml files (see above or [schemas](schemas)
    - these files contain the properties of the sources (name, description, columns, tests etc.)
- folder [sources_to_be_replaced](sources_to_be_replaced)
    - temporary folder that contains sources that are not sources in the dbt sense (on CDW tables that are supplied directly from DB2 via INSERT INTO)
    - special cases that need to be replaced as soon as possible
- folder target
    - in addition to the compiled scripts, contains other config files that are very important for internal processing
    - folder does not get pushed to the remote repository
- folder [tests](tests)
    - location of data tests
- folder venv
    - folder of the virtual environment that has been created during the setup
    - contains the source code of all installed components
    - folder does not get pushed to the remote repository
- folder [zzz_templates](zzz_templates)
    - contains several templates for different use cases / dbt components
    - <span style="color:red">will be extended by the blueprints developed so far</span> <br />
- file [.gitignore](.gitignore)
    - specifies intentionally untracked files that Git should ignore
    - these files therefore will not get pushed into the remote repository
- file [dev_guidelines.md](dev_guidelines.md)
    - <span style="color:red">reading the file is essential!</span> <br />
    - the central document that defines the development and style specifications
- files .pre-commit-config.yaml, .sqlfluff, .sqlfluffignore and .yamllint
    - config files of packages that are used to ensure standardization
    - for details see [dev_guidelines.md](dev_guidelines.md#supporting-packages-in-use)
- file packages.yml
    - config file that contains the packages and its versions to be installed
- file requirements.txt
    - config file that contains the tools and its versions to be installed
- file dbt_project.yml
    - config file of the dbt project itself

<br />

In addition important files (outside of the repository) or websites:
- ```profiles.yml```
    - normally already configured during the initial setup
    - for details see [install_and_config.md](install_and_config.md#configuring-and-testing-your-dbt-installation)
- [Azure Remote Repository](https://dglecom@dev.azure.com/dglecom/DataHub/_git/Dbt)
    - central remote repository
    - contains the main branch as well as all the development branches
    - git workflow described in [dev_guidelines.md](dev_guidelines.md#development-process-git-workflow)
- [Confluence documentation](https://confluence.douglas.group/display/DF/dbt)
    - for now docs on dbt packages and dbt versions to be used
- dbt docs / knowledgebase
    - The courses that are available free of charge from dbt itself are ideal for getting started with dbt. These cover the most important points for getting started. (https://courses.getdbt.com/collections)
    - dbt offers extensive documentation on handling and all individual components (https://docs.getdbt.com/docs/introduction)
    - It is also a good idea to join the dbt slack community, as it is very active and you usually get prompt feedback (sometimes directly from the developers themselves) (https://www.getdbt.com/community/join-the-community/)

<br />
<br />


[table of contents / back to top](#top)
<div id="project-guidelines"></div>

## Project guidelines

The development and style guidelines are as mentioned above already defined in [dev_guidelines.md](dev_guidelines.md). <span style="color:red"> Please make sure to read this file before you start developing.</span> Since this is a very important file, please do not hesitate to raise your hands if there is something missing, unspecified etc. Our common goal should be that this file "lives" and is continuously optimized so that it is of the best possible help to all of us.

<br />
<br />


[table of contents / back to top](#top)
<div id="dbt-basics"></div>

## dbt - Basics

In order to make the start as easy as possible, at least a typical workflow and the most important terms for the beginning are briefly explained below. The descriptions do not claim to be complete, but should help to familiarize yourself with working with dbt and the most important terms in a first step.

In advance for information: At Douglas we use [dbt Core](https://docs.getdbt.com/docs/get-started/getting-started-dbt-core), which is dbt's on-prem solution. The project setup will be supplemented by [prefect](https://www.prefect.io/), which will be responsible for scheduling the jobs.

dbt maps the T to ETL.  It therefore focuses on the transformations between the different warehouse levels. A **characteristic dbt workflow** could look like this: <br />

<span style="color:grey">note that the "technical" workflow regarding git etc. is already described in the [development and style guide](dev_guidelines.md#development-process-git-workflow)</span> <br /> <br />

1. The development process thus begins with the creation/publication of the ```sources```.
    - As the extraction normally is done by team Data Processing, the sources will mostly rely on tables that are stored in the staging area.
    - Sources are defined in yml files
    - All already created and configured source yml files can be found under [\sources\01_stg](sources\01_stg)
    - further dbt sources/details on this:
        - https://docs.getdbt.com/docs/build/sources
<br />
<br />
2. Based on that the processing of the data is implemented by developing ```models``` or ```snapshots```.
    - In a next step the models and snapshots will reference the already created sources by using the [source function](https://docs.getdbt.com/reference/dbt-jinja-functions/source).
    - In addition, models can reference each other by using the [ref function](https://docs.getdbt.com/reference/dbt-jinja-functions/ref). This is the most important function, as models are built to be "stacked" on top of one another (applies to the relation between sources and models as well as to models within another). The ref function therefore under the hood builds the dependency graph.
    - Models and snapshots basically consist of a config block and SQL statements.
    - Models and snapshots developed so far can be found under [\models](models) respectively [\snapshots](snapshots)
    - further dbt sources/details on this:
        - https://docs.getdbt.com/docs/build/sql-models
        - https://docs.getdbt.com/docs/get-started/getting-started/building-your-first-project/build-your-first-models
        - https://docs.getdbt.com/docs/build/snapshots
<br />
<br />
3. ```Documentation``` of your model/snapshot
    - Just as with sources, target models/snapshots are documented in yml files.
    - Schema yml files already created (for models and snapshots) can be found under [\schemas](schemas)
    - These files describe the model/snapshot itself, the columns and their descriptions (referenced by the doc function) as well as tests (these will be discussed in more detail in the following)
    - The column descriptions can be found under [\docs\database](docs\database). They are each embedded in a named docs block and referenced by that name and the addressed doc function in the yml file (as described here: https://docs.getdbt.com/reference/dbt-jinja-functions/doc)
<br />
<br />
4. Add ```tests``` to your resources
    - are used to improve the integrity of the SQL in each model/snapshot etc.
    - currently we make use of the on-board generic tests (especially ```unique``` and ```not_null```; there are also ```accepted_values``` and ```relationships```)
    - as the project duration increases, ```singular tests```/```custom tests``` will certainly gain in importance
    - tests are basically SQL queries that examine the data for defined assumptions
    <br /> &rarr; statements seek to grab "failing" records
    <br /> &rarr; consequently if you get a resultset, the test fails
    - further (dbt) sources/details on this:
        - https://docs.getdbt.com/docs/build/tests
        - [Development and Style Guide on Testing](dev_guidelines.md#testing)
        - https://docs.getdbt.com/guides/best-practices/writing-custom-generic-tests
<br />
<br />
5. If necessary: Add your model configuration to the dbt_project.yml
    - When, among other things, may it be necessary?
        - when you added a new schema
        - when you have to specify a [materialization](https://docs.getdbt.com/docs/build/materializations) other than default for that part of the project
        - when you want to add [tags](https://docs.getdbt.com/reference/resource-configs/tags)
    - further (dbt) sources/details on this:
        - https://docs.getdbt.com/reference/dbt_project.yml
        <br /> &rarr; here you can find all the available configs for the different resources (models, seeds, snapshots, sources, tests etc.)
<br />
<br />
6. Test your model
    - Run your model/snapshot and verify if it works and processes the data as expected.
    - Execute the corresponding tests and check that these also work as expected.
<br />
<br />
7. Commit the changes, fix possible violations regarding the development and especially style guide
    - As already mentioned above, the git workflow is described in the [development and style guide](dev_guidelines.md#development-process-git-workflow).
    - As soon as a commit occurs, pre-commit and all associated packages automatically become relevant, as they check compliance with the rules. Therefore rule violations will be raised during the commit attempt. You must clean these up before you can ultimately complete the commit successfully.
    - Details on this can be found in [this section of the development and style guide](dev_guidelines.md#supporting-packages-in-use)
<br />
<br />
8. Push your development branch into the remote repository and create a pull request
    - Final step to publish and merge your development into the main branch.
    - Procedure also already described in the git workflow.