# :octicons-git-pull-request-16: How To Create A Pull Request

**Version control**(1) is a critical part of the analytics engineering workflow
– it’s impossible to produce high quality code by an even
moderately-sized team without a strong code review processes in place.
{ .annotate }

1. Version control tracks every change to code and stores it in a special database.

    If developers make a mistake, they can go back a step and compare previous versions of code to fix the problem without greatly disturbing team members.

    We use **Azure DevOps :material-microsoft-azure-devops:** ([`Dbt`](https://dev.azure.com/dglecom/DataHub/_git/Dbt)) as our version control service.

An important element of reviewing **:octicons-git-pull-request-16: Pull Requests** (_PRs_)(1) for analysts is providing feedback
to help ourselves become better analytics engineers.
{ .annotate }

1. In their simplest form, **pull requests** are a mechanism for a developer to notify team members that they have completed a feature.

    Once their feature branch is ready, the developer files a pull request via their **Azure DevOps :material-microsoft-azure-devops:** account. This lets everybody involved know that they need to review the code and merge it into the `qa` branch.

    But, the pull request is more than just a notification – **it’s a dedicated forum for discussing the proposed feature**.

    If there are any problems with the changes, teammates can post feedback in the pull request and even tweak the feature by pushing follow-up commits. All of this activity is tracked directly inside of the pull request.

!!! note
    You can find our **Azure DevOps :material-microsoft-azure-devops:** pull request template here: [**pull_request_template.md**](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=/pull_request_template.md)

!!! info Why Good Pull Requests Matter
    Well-crafted PRs reduce confusion, speed up reviews, and minimize mistakes. For the person making changes, a clear PR helps organize thoughts, prevents oversights, to learn from feedback and serves as a documented explanation of decisions. For the reviewer, structured PRs provide necessary context to understand code logic, business rules, or model dependencies, making it easier to spot possible issues and ensure accuracy. For the code base, disciplined PR practices create an auditable change history, keep data models consistent, and reduce the risk of introducing errors or “data debt” that could cause downstream reporting issues or unclear lineage over time.

These are our agreed rules to review an analytics pull request:

![image](./assets/pr_checklist.png)
## :material-check: Correct naming of branch and PR title

**Checkout Feature Branch**: When starting a new feature, the developer must create a new branch from the [**`qa`**](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=%2F&version=GBprod&_a=contents) branch following our naming conventions.

```sh title="Creating new feature branch"
git checkout qa
git pull origin qa
git checkout -b SNFL-XXXX # Jira ticket number (1)
```

1.  :man_raising_hand: It has to adhere to our branch naming guidelines. We do automatic check of the branch name during [**CI checks**](../devops/ci_cd.md) in Azure Pipelines.

The title of the [**:octicons-git-pull-request-16: Pull Request**](../devops/envs.md#pull-request) has to start with the :simple-jira: Jira ticket number in **square brackets** like `[SNFL-1234]` followed by a **single whitespace**. The first letter of your title must be **capitalised**.

## :material-check: Represents one logical unit of work

We’ve all been there – you just have a few quick changes to make and you
already have a kind-of related branch open. So… just pop a few more
changes in, write a rambling description, and submit the pull request.
It’s fast, easy, but it comes with big downsides:

- understanding multiple unrelated changes is an enormous pain for your reviewer,
- rolling back changes becomes much more challenging,
- and any delays in getting part of the PR approved end up delaying the entire batch of changes.

<figure markdown>
![image](./assets/lgtm.png){: style="height:300px"}
</figure>

A good pull request should solve a specific thing. While this might take
a bit more **Git :simple-git:** work—creating new branches and switching between branches
if you context switch—this route pays off in increased PR throughput and
less reviewer frustration.

## :material-check: Description/Motivation provides context

The submitter should spend the time to write up a good description of
the thing they are solving: What’s the rationale for this change? This
will set the context for your review. You should be able to read the
description and know what to expect before even looking at the code. If
you can’t, ask for more detail from the submitter!

It is super hard to go back and understand **why** we did certain things.
Good descriptions help our future selfs.

## :material-check: Continuous integration tests have completed successfully

We have a [**CI environment**](../devops/ci_cd.md) set up using [**Azure Pipelines :material-microsoft-azure-devops:**](https://learn.microsoft.com/de-de/azure/devops/pipelines/?view=azure-devops) to test pull requests. Our eyes can
probably review all of the items in this checklist, but if a project has
150 models, we can’t trust our feeble human brain to catch all errors.

When a PR is opened, the changes within the PR will be run and tested, with the
status reported back into the PR interface. Getting a green check that
the PR ran and passed the CI is the best fail safe to ensure there
aren’t breaking changes.

For further information regarding the specific CI checks see
[**CI/CD**](../devops/ci_cd.md) and [**:simple-snowflake: PR environment**](../devops/envs.md#pull-request).

<figure markdown>
![image](./assets/ci_checks.png){: style="width:600px"}
</figure>

## :material-check: Code adheres to the project’s style guide

When we review a PR that has inconsistent formatting, it takes longer
for our brains to read and understand what the code is trying to
accomplish.

A style guide may feel tyrannical – it’s as if you’re saying “**write code
my way!**” – but it’s critical to share common coding style when a code
base is maintained by a team. If there are no shared conventions, every
single contributor will be annoyed at everyone else’s wonky conventions.

We have two major **style guides**, which the submitter has to adhere to:
[:simple-dbt: dbt Style Guide](../style_guides/dbt.md) &
[SQL Style Guide](../style_guides/sql.md)

!!! tip

    If code in the PR is outside of the style guides, add a note in your
    review and link to the style guide to have it updated.

## :material-check: The models have basic tests

[**Data testing**](../devops/data_testing.md) is the practice of making assertions about your data, and
then testing whether these assertions are valid. This concept can be
used to test both the quality of your source data and to validate that
the code in your data models is working as intended.

It’s all about **trust**: Without tests, end users and analysts can never
quite trust the data being delivered. This is the reason why we have
written a [**comprehensive test concept**](../devops/data_testing.md) for different parts of our architecture using [`dbt test` :simple-dbt:](https://docs.getdbt.com/docs/build/tests) in combination with [`dbt-expectations`](https://github.com/calogica/dbt-expectations), which has to be verified by the
reviewer in the pull request.

The results of these tests can be viewed in [**Elementary**](https://witty-pond-03a16a603.5.azurestaticapps.net/#/report/dashboard).

## :material-check: Code Comments and documentation is added

If the change is doing something complex, adding documentation in the
project is helpful for the same reasons the pull request description is
important – the submitter will know more about the change now, when they
are making it, than they will a year from now. Gotchas and intricacies
of the data should be **explained when the transformation logic** is still
fresh in the mind.

Additionally, new columns in both the different [**modelling layers**](../modelling/enterprise_data_model.md) need to be documented in [**:simple-dbt: dbt** `docs`](https://docs.getdbt.com/docs/build/documentation) so that they are semantically and contextually understandable to our end users.

But this is not where the documentation stops… depending on the change, adjustments to this [**documentation**](../index.md) in **MkDocs** are sometimes required when development policies are changed or new [**Data Sources :octicons-database-24:**](../integrations/data_sources.md) are added.

## :material-check: Code is DRY

The hardest part of reviewing another modellers work is understanding
the problem the person is trying to solve and ensuring that they way
they structured their solution is actually the **best** way to solve the
problem.

This is challenging! The solution presented may provide the correct
results but it is your goal as the reviewer to make recommendations for
the long term health of the project, as well.

!!! tip "You will often not get this 100% correct the first time (_#refactoring_)…"

    Keep in mind:

    1. **The piece of the query should be tested to avoid future errors**
        - Does the modeller/engineer repeat code?
        - Does the work duplicate logic that already exists? (this requires a pretty broad understanding of the entire project)

    2. **Can the** [DAG](https://docs.getdbt.com/terms/dag) **be modified so that fields can be defined earlier and then cascaded more seamlessly?**

    3. **Should parts of the code be pulled in macros? Or, can macros from** [`dbt-utils`](https://hub.getdbt.com/fishtown-analytics/dbt_utils/latest/) **be utilized?**

    4. **In a complex model, can [CTEs](https://docs.getdbt.com/terms/cte) be broken up into models of their own? This is helpful if:**
        - The piece of the query can be used elsewhere in the project
        - The piece of the query should be tested to avoid future errors

## :material-check: Data returns expected results

This should be self-evident: not only should a look at the code be
taken, but also a look at the data. In the query view, it should
basically be checked whether the data meets the requirements.

Have a look into the respective [**:simple-snowflake: Snowflake environments**](../devops/envs.md).

## :material-check: Models are materialized appropriately

If a model is built to be queried in the business intelligence layer,
the model should be materialized as a [`table`](https://docs.getdbt.com/terms/table).
This ensures good performance for the user. Some of this is also going
to be layer specific – you should have a look into the specific
documentation:

- [`stg` environment](../modelling/stg.md)
- [`dl` environment](../modelling/dl.md)
- [`cdw` environment](../modelling/cdw.md)

## :material-check: Access controls are in place and Snowflake objects are created

When submitting a PR, you must ensure that proper access controls are in place to maintain security and prevent unauthorized access. It is essential to verify that permissions are correctly assigned and that only the necessary users or roles have access to the relevant data – please have a look into our [**:material-lock-open: Role-based Access Control (RBAC)**](../devops/rbac.md) approach.

Additionally, some Snowflake objects, such as databases, must be created using [**:material-robot: Titan**](../devops/rbac.md#titan-titan-for-rbac-management) ([`titan`](https://github.com/Titan-Systems/titan)). This ensures consistency, compliance with internal standards, and proper management of database objects.

## :material-check: Identify and declare PII information

It's **really important** to spot _PII_(1) because that's the stuff that can reveal our personal details like names, addresses, or social security numbers. By finding and safeguarding PII, we keep our private info safe and make sure nobody messes with it without permission.
{ .annotate }

1. **Personally identifiable information** (_PII_) is any data that could potentially identify a specific individual.

We will develop a set of tools like [**:material-domino-mask: Dynamic Data Masking**](../devops/masking.md) that allows us to encode or also make available this information in the various levels of our architecture according to need and requirement.

## :material-check: Naming is clear and consistent

**Naming. Is. Hard.**

Getting naming right ensures that the submitter, along with other
analysts on the team, will be able to quickly incorporate changes into
their analysis.

We agreed on some very clear rules how to name things – it has to be
consistent with our naming conventions in

- [:material-compass-rose: **Enterprise Data Model**](../modelling/enterprise_data_model.md)
- [:simple-dbt: **dbt Style Guide**](../style_guides/dbt.md)
- [**SQL Style Guide**](../style_guides/sql.md)

!!! info
    If code in the PR is outside of the naming conventions, add a note in
    your review and link to the style guide to have it updated.

## Additional notes
!!! warning Review Your Work First
    Before requesting a review, double-check your own PR. Annotate complex queries, flag any non-obvious trade-offs or strange patterns, and clarify business rules embedded in SQL or transformation logic. This preempts reviewer questions and demonstrates ownership.

!!! tip Engage Actively with Reviewers
    Respond promptly to all reviewer comments, addressing every suggestion or question. If any out-of-scope issues are raised, document them and create follow-up tickets so nothing gets lost. Only merge when all feedback has been resolved and you’ve confirmed your changes are production ready and fully understood.
