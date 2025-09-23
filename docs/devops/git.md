# :material-git: Git branching & release workflow

This guide outlines the :material-git: **Git workflow** in our development team for the **Azure DevOps** :material-microsoft-azure-devops: repository [`Dbt`](https://dev.azure.com/dglecom/DataHub/_git/Dbt).

It aims to ensure a clear and structured approach to development, integration, and deployment, with multiple layers of review and testing to maintain the quality and stability of our data pipelines in production. This workflow leverages long-living branches, feature branches, and regular integration with our CI/CD tool Azure Pipelines.

## 💪 Motivation

Our **:material-git: Git workflow** is quite specific to the needs of our project and team, so the decisions made may require some explanation to external third parties and new team members.

It is desired that there is an **environment for quality assurance** for development efforts and new features. This is not unusual so far, but individual features in this environment sometimes have a different maturity.

For example, think of major adjustments to core dbt models whose effects are to be tested integratively in a **production-like environment** with *almost* realistic data - sometimes even by direct business stakeholders outside our team. Other, smaller features may have much shorter dwell times in quality assurance.

As a result, an entire branch like [**`qa`**](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=%2F&version=GBprod&_a=contents) can never be merged directly into a production branch ([**`prod`**](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=%2F&version=GBqa&_a=contents)), as it cannot be guaranteed that   in quality assurance ([**`qa`**](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=%2F&version=GBprod&_a=contents)) can be merged to production **in their entirety** at the time of a release cycle.

In order to take this into account, features declared as "[*finished*](#move-jira-ticket-to-release-swim-lane)" by the developer are put into production using a **release branch** as an intermediary.

## 🌱 Branch Structure

### :material-source-branch: Feature (or Bugfix) Branches

Feature and bugfix branches are created from the [**`qa`**](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=%2F&version=GBprod&_a=contents) branch for the development of **individual features** or **bug fixes**. Each feature or bug fix should be developed in its **own feature/bugfix branch** to ensure isolation and prevent conflicts with other ongoing work – this also means that a **new :simple-jira: Jira ticket must always be created** for each commit/merge in the [**`qa`**](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=%2F&version=GBprod&_a=contents) branch. Please, note that *feature* in this context means **any change** that we would like to integrate into the qa branch, regardless if it is part of a larger development or not (for example a change request of an existing model, documentation update, Prefect job update, etc).

Feature and bugfix branches are merged back into the [**`qa`**](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=%2F&version=GBprod&_a=contents) branch using a [**:material-source-pull: Pull Request**](../howto/pr.md) once development, testing, and code review are complete.

!!! info "Naming convention for :material-source-branch: Feature Branches"

    The naming convention for feature/bugfix branches is the **:simple-jira: Jira ticket number** (e.g. `SNFL-1234`).

!!! danger "Don't let your features sit in the [**`qa`**](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=%2F&version=GBprod&_a=contents) branch for too long!"

    It is **imperative** to avoid leaving features ‘*too long*’ in the [**`qa`**](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=%2F&version=GBprod&_a=contents) branch. As dependencies build up and build on each other in **:simple-git: Git** over time, it is imperative to deploy features as soon as possible to [**`prod`**](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=%2F&version=GBqa&_a=contents).

    If a developer builds a new feature based on a feature from a (potentially) different developer that has **not yet been deployed**, their new contribution cannot be deployed (or can only be deployed together) with their colleague's feature. The understanding of these dependencies is also problematic when preparing a [release](#prepare-for-production-release).

    Accordingly, the aim of the entire team is to minimise the differences between the [**`qa`**](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=%2F&version=GBprod&_a=contents) and [**`prod`**](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=%2F&version=GBqa&_a=contents) branches.

    ‼️ As a consequence, this also means that faulty, superfluous or no longer used features **must be removed** from the [**`qa`**](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=%2F&version=GBprod&_a=contents) branch if they are not/never deployed to [**`prod`**](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=%2F&version=GBqa&_a=contents). Preferably, the corresponding feature from [**`qa`**](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=%2F&version=GBprod&_a=contents) branch **should not be reverted**, but a bugfix PR should be created against [**`qa`**](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=%2F&version=GBprod&_a=contents), after which the associated features/bugfixes are then deployed together to [**`prod`**](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=%2F&version=GBqa&_a=contents).

### :material-source-branch-plus: Long-Living Branches

* [**`qa`**](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=%2F&version=GBprod&_a=contents): The main (`default` & `compare`) development branch where all features are tested together. This branch reflects the latest state of the project in a [**:simple-snowflake: QA environment**](envs.md#quality-assurance).
* [**`prod`**](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=%2F&version=GBqa&_a=contents): The production branch that holds the code currently deployed in the production environment. It should always be stable.

### :material-source-branch-check: Release Branches

Temporary branches created from the [**`prod`**](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=%2F&version=GBqa&_a=contents) branch to prepare for a new production release. Release branches are used to collect and test the features from [**`qa`**](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=%2F&version=GBprod&_a=contents) branch that are ready for production. Once the release branch is thoroughly tested, it is merged into the [**`prod`**](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=%2F&version=GBqa&_a=contents) branch.

!!! info "Naming convention for :material-source-branch-check: Release Branches"

    The naming convention for release branches is the **release date** in a parent folder (e.g. `release/2024-08-13`).

<figure markdown>
![Squash merge](./assets/git_workflow.png){ width="800px" }
<figcaption>Our Douglas Git Workflow</figcaption>
</figure>

## ⚙️ Development Workflow

### :fontawesome-solid-1: Start a new Feature

**Checkout Feature Branch**: When starting a new feature, the developer must create a new branch from the [**`qa`**](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=%2F&version=GBprod&_a=contents) branch.

!!! tip "Refresh your local [**`qa`**](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=%2F&version=GBprod&_a=contents) branch"

    Always refresh your local [**`qa`**](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=%2F&version=GBprod&_a=contents) branch before creating a new branch to have the latest advancements in your feature branch and reduce merge conflicts.

```sh title="Creating new feature branch"
git checkout qa
git pull origin qa
git checkout -b SNFL-XXXX # Jira ticket number (1)
```

1.  :man_raising_hand: It's good practice to have coherent branch naming guidelines in a software project. We do automatic check of the branch name during [**CI checks**](ci_cd.md) in Azure Pipelines.

    The following regular expression pattern is allowed: `SNFL-[0-9]{4}-?`

    A branch name…

    * has to start with the JIRA project ticket number, e.g. **SNFL-1234**
    * is (optionally) allowed so suffix the branch name with arbitrary text input, but it has to be separated by a hyphen (-)

    _Valid:_

    * SNFL-1234
    * SNFL-5678-this-is-a-test

    _Not valid:_

    * snfl-1234
    * SNFL-123
    * SNFL-1234thisisatest
    * test-SNFL-1234

**Develop and Test in Isolation**: All development and initial testing should be done within this feature branch. This ensures that changes are isolated from others until they are ready to be integrated. All work should be done in your own [**development environment**](envs.md#development).

### :fontawesome-solid-2: Open a Pull Request to [**`qa`**](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=%2F&version=GBprod&_a=contents) branch

**Open Pull Request**: Once the feature is developed and tested locally, the developer should open a [**:material-source-pull: Pull Request**](../howto/pr.md) (*PR*) in Azure DevOps from the feature branch to the [**`qa`**](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=%2F&version=GBprod&_a=contents) branch.

You can set your pull request to "[**Autocomplete**](https://learn.microsoft.com/en-us/azure/devops/repos/git/complete-pull-requests?view=azure-devops&tabs=browser#set-a-pull-request-to-autocomplete)", so your pull request will automatically be merged if **all merge criteria** are successfully met:

* All pull request comments are **resolved** ✅
* The **last commit** on the pull request has **at least one approval** by a team member. ✅
* The **CI checks** in Azure Pipelines were successful. ✅
* The **most recent** commit pusher has not approved her own changes. ❌

!!! tip "Locally rebase to [**`qa`**](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=%2F&version=GBprod&_a=contents) branch before opening a PR"

    **Rebasing** *before* opening a [**:material-source-pull: Pull Request**](../howto/pr.md) is beneficial because it aligns your feature branch with the latest changes from the **base branch** (which is [**`qa`**](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=%2F&version=GBprod&_a=contents)).

    This reduces the chances of **conflicts** during the merge, keeps the commit history **clean**, and ensures that your code is **compatible** with the most recent updates, making the review process **smoother**.

    ```sh
    git rebase -i qa
    ```

    See [**:material-youtube: Git Rebase & Squash in VS Code**](https://www.youtube.com/watch?v=3o_01F04bZ4) for more information.

**Code Review and Automatic Checks**: The PR will undergo a thorough [**review**](../howto/pr.md) by other team members. Additionally, Azure Pipelines will automatically run [**CI checks**](ci_cd.md) like linting, unit tests, and other checks to ensure code quality and adherence to team standards – you will find your database artifacts in [**:simple-snowflake: PR environment**](envs.md#pull-request).

Code reviews are a **team effort**, and *everyone is responsible* for ensuring quality. By participating in reviews, we help each other catch issues early, share knowledge, and maintain high standards across our codebase. Every member of the Azure DevOps Team [`DBT-PRs-Reviewers`](https://dev.azure.com/dglecom/DataHub/_settings/teams?subjectDescriptor=vssgp.Uy0xLTktMTU1MTM3NDI0NS0yNDU4NjU5NDc2LTIyMjc4NzQxMTItMjIwMDY1MzEwMS0yOTI5MjEyMTIzLTEtMjg1NTM4NDk2OS00NjUxNjg5NjQtMjY3NjUwODYyMC0xNTkyMTAwOTM0) is eligible to approve PRs.

!!! warning "Bypassing merge requirements"

    In some **rare cases**, it's allowed by members of [`DBT-PRs-Reviewers`](https://dev.azure.com/dglecom/DataHub/_settings/teams?subjectDescriptor=vssgp.Uy0xLTktMTU1MTM3NDI0NS0yNDU4NjU5NDc2LTIyMjc4NzQxMTItMjIwMDY1MzEwMS0yOTI5MjEyMTIzLTEtMjg1NTM4NDk2OS00NjUxNjg5NjQtMjY3NjUwODYyMC0xNTkyMTAwOTM0) to [**bypass the merge requirements**](https://learn.microsoft.com/en-us/azure/devops/repos/git/branch-policies?view=azure-devops&tabs=browser#bypass-branch-policies) mentioned above, such as in critical situations or urgent bug fixes.

    This should only be done with **team approval** and **careful consideration** to ensure it doesn't compromise code quality or stability. It is mandatory to write down a short explanation on **why** this is done.

**Squash and Merge**: Upon approval and passing all checks, the feature branch will be merged into [**`qa`**](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=%2F&version=GBprod&_a=contents) branch using the ***squash merge*** (1) strategy. This means that the **entire feature** will be represented as a **single commit** in the [**`qa`**](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=%2F&version=GBprod&_a=contents) branch.
{ .annotate }

1. **Squash merging** is a merge option that allows you to condense the Git history of feature branches when you complete a pull request.

    Instead of each commit on the feature branch being added to the history of the [**`qa`**](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=%2F&version=GBprod&_a=contents) branch, a squash merge adds all the file changes to a **single new commit** on the [**`qa`**](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=%2F&version=GBprod&_a=contents) branch.

    Squash merge commit **doesn't** have a reference to the feature branch, it will produce a **new commit** that contains all changes from the feature branch. Furthermore it is recommended to delete the feature branch to prevent any confusion.

    <figure markdown>
    ![Squash merge](./assets/squash-branch-merge.png){ width="300px" }
    <figcaption></figcaption>
    </figure>

    A simple way to think about this is that squash merge gives you just the file changes, and a regular merge gives you the file changes and the commit history.

    ℹ️ For more information see [**Microsoft documentation**](https://learn.microsoft.com/en-us/azure/devops/repos/git/merging-with-squash?view=azure-devops).

??? example "How to squash your feature branch?"
    It is **not necessary** to execute the following Git commands locally, as these steps are executed automatically by :material-microsoft-azure-devops: Azure DevOps. These commands are just for reference.

    ```sh title="Squashing a feature branch"
    git merge --squash SNFL-1234
    git commit -m "Add feature <feature-name>"
    git push origin qa
    ```

    See [**:material-youtube: Git Rebase & Squash in VS Code**](https://www.youtube.com/watch?v=3o_01F04bZ4) for more information.

The branch policy is already restricted to this merge type, so an alternative selection should not even be possible.

<figure markdown>
![Squash merge](./assets/squash-merge.png){ width="300px" }
<figcaption></figcaption>
</figure>

**Test in :simple-snowflake: QA environment**: After merging to [**`qa`**](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=%2F&version=GBprod&_a=contents), the feature is available for testing in the integrated [**:simple-snowflake: QA environment**](envs.md#quality-assurance) with other features. The developer should conduct tests to ensure their feature works well with other integrated features.

### :fontawesome-solid-3: Move Jira Ticket to "Release" Swim Lane
Once testing in the [**:simple-snowflake: QA environment**](envs.md#quality-assurance) is complete and the feature is deemed **stable**, the developer must move the corresponding Jira ticket to the "**release**" swim lane. This indicates that the feature is ready to be included in the next release.

!!! note annotate "What is our :material-clock-time-four-outline: release schedule?"

    As a team, we've decided to implement **weekly releases**. Each release starts on **Tuesday morning**. All tickets moved to the "**release**" swim lane in Jira by end of **Monday EOB** (1) time will be included in this release.

    However, in the case of urgent issues, **:hot_pepper: hot fixes** can bypass the weekly schedule to ensure critical problems are resolved immediately. These hot fixed should be name spaced like

    ```sh
    git checkout -b hotfix/<release-version>.<hotfix-version> # e.g. hotfix/2024-08-12.1
    ```

1.  ℹ️ Abbreviation for **E**nd **O**f **B**usiness: the end of the working day or the business day.

### :fontawesome-solid-4: Prepare for Production Release
**Create a :material-source-branch-check: Release Branch**: Once a week, a team member will create a new release branch from the [**`prod`**](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=%2F&version=GBqa&_a=contents) branch.

```sh title="Creating Release branch"
git checkout prod
git pull origin prod
git checkout -b release/<release-version> # e.g. release/2024-08-12
```

**Cherry-Pick Features**: Features marked for release will be [**cherry-picked**](https://git-scm.com/docs/git-cherry-pick) from the [**`qa`**](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=%2F&version=GBprod&_a=contents) branch into the release branch. Cherry-picking should be done **chronologically** in ascending order, with the newest commits in [**`qa`**](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=%2F&version=GBprod&_a=contents) being the **latest** in the release branch.

```sh title="Cherry picking features from QA branch"
git cherry-pick <commit-hash>
```
```sh title="After resolving potential merge conflicts"
git cherry-pick --continue
```

!!! danger "Drawbacks of `git cherry-pick`"

    [**Cherry-picking**](https://git-scm.com/docs/git-cherry-pick) instead of merging can introduce several drawbacks:

    * Cherry-picking individual commits can disconnect them from their original context, making it harder to understand the changes in relation to the rest of the codebase.
    * The commit history becomes fragmented and harder to follow, as cherry-picking does not retain the full context of branch merges.
    * Managing a codebase with frequent cherry-picks requires careful tracking to ensure that all necessary changes are included and that nothing is inadvertently omitted or applied multiple times.

    See [**💪 Motivation**](git.md#motivation) on why we deliberately choose this workflow/strategy.

**Open Pull Request to [**`prod`**](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=%2F&version=GBqa&_a=contents)**: After cherry-picking the required features, the release manager should open a PR from the release branch to the [**`prod`**](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=%2F&version=GBqa&_a=contents) branch. This PR represents the new *release candidate*. The **title** of the PR has to be in the format `[RELEASE] YYYY-MM-XX - "Release Title"` where `YYYY-MM-XX` is the release date and `"Release Title"` should be the name of a perfume (funny, huh?).

!!! note annotate "Running Models in `Full-Refresh Mode` in PRE-PROD and PROD Pipelines"
    * If you want the models to be executed in **full-refresh** mode within the PRE-PROD (CI) pipeline, you must add the **full-refresh** tag to the corresponding release pull request. Alternatively, using the **retry** tag often suffices, as it will re-run any models that failed during the intial dbt run

    * In the **PROD (CD) Pipeline**, things work a bit differently: any models that fail during the **dbt run** step are automatically retried in **full-refresh mode**. If the models succeed during the **retry in full-refresh mode **, the pipeline must be triggered again with a **Rerun failed jobs** otherwise, the Flows won’t be deployed within the Prefect PROD environment. If you want all models — even those that did not fail — to run in full-refresh mode, you need to add the full-refresh tag to the latest committed Pull Request. To find the latest completed Pull Request (PR) in the Release have a look in Azure DevOps under **Repos -> Pull requests -> Completed**. Once found, add the **full-refresh** tag to it. Finally, rerun PROD-Pipeline; it'll then execute all models in full-refresh mode.

### :fontawesome-solid-5: Pre-Production Testing and Deployment
**Integrated Testing in [:simple-snowflake: Pre-Prod Environment](envs.md#pre-production)**: Azure Pipelines will run tests on the release branch in a pre-production environment. These tests ensure that the individual features (_remember feature = commit, huh?!_) **work together** as expected.

**Merge to [**`prod`**](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=%2F&version=GBqa&_a=contents):** If all merge criteria are met,

* All pull request comments are **resolved** ✅
* The **last commit** on the pull request has **at least one approval** by a team member. ✅
* The **CI checks** in Azure Pipelines were successful. ✅
* The **most recent** commit pusher has not approved her own changes. ❌

the release branch is merged (back) into the [**`prod`**](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=%2F&version=GBqa&_a=contents) branch, making the features available in the [**:simple-snowflake: Production Environment**](envs.md#production).

??? example "How to merge your release branch?"
    It is **not necessary** to execute the following Git commands locally, as these steps are executed automatically by :material-microsoft-azure-devops: Azure DevOps. These commands are just for reference.

    ```sh title="Merging a release branch"
    git merge --no-ff release/<release-version>
    git push origin prod
    ```

**Deploy to Production:** Once merged into [**`prod`**](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=%2F&version=GBqa&_a=contents), the new code is ready for deployment to the [**:simple-snowflake: Production Environment**](envs.md#production).
