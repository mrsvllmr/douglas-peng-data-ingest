# :octicons-git-pull-request-16: How To Create A Pull Request

**Version control**(1) is a critical part of the analytics engineering workflow
– it’s impossible to produce high quality code by an even
moderately-sized team without a strong code review processes in place.
{ .annotate }

1. Version control tracks every change to code and stores it in a special database.

    If developers make a mistake, they can go back a step and compare previous versions of code to fix the problem without greatly disturbing team members.

    We use **Azure DevOps :material-microsoft-azure-devops:** ([`PENG-data-ingest-framework`](https://dglecom@dev.azure.com/dglecom/DataHub/_git/PENG-data-ingest-framework)) as our version control service.

An important element of reviewing **:octicons-git-pull-request-16: Pull Requests** (_PRs_)(1) for analysts is providing feedback
to help ourselves become better analytics engineers.
{ .annotate }

1. In their simplest form, **pull requests** are a mechanism for a developer to notify team members that they have completed a feature.

    Once their feature branch is ready, the developer files a pull request via their **Azure DevOps :material-microsoft-azure-devops:** account. This lets everybody involved know that they need to review the code and merge it into the `main` branch.

    But, the pull request is more than just a notification – **it’s a dedicated forum for discussing the proposed feature**.

    If there are any problems with the changes, teammates can post feedback in the pull request and even tweak the feature by pushing follow-up commits. All of this activity is tracked directly inside of the pull request.

!!! note
    You can find our **Azure DevOps :material-microsoft-azure-devops:** pull request template here: [**pull_request_template.md**](https://dev.azure.com/dglecom/DataHub/_git/PENG-data-ingest-framework?path=%2F.azuredevops%2Fpull_request_template%2Fbranches%2Fmain.md&version=GBmain&_a=preview)

!!! info Why Good Pull Requests Matter
    Well-crafted PRs reduce confusion, speed up reviews, and minimize mistakes. For the person making changes, a clear PR helps organize thoughts, prevents oversights, to learn from feedback and serves as a documented explanation of decisions. For the reviewer, structured PRs provide necessary context to understand code logic, business rules, or model dependencies, making it easier to spot possible issues and ensure accuracy. For the code base, disciplined PR practices create an auditable change history, keep data models consistent, and reduce the risk of introducing errors or “data debt” that could cause downstream reporting issues or unclear lineage over time.

**Checkout Feature Branch**: When starting a new feature, the developer must create a new branch from the [**`main`**](https://dglecom@dev.azure.com/dglecom/DataHub/_git/PENG-data-ingest-framework) branch following our naming conventions.

```sh title="Creating new feature branch"
git checkout main
git pull origin main
git checkout -b SNFL-XXXX # Jira ticket number (1)
```

1.  :man_raising_hand: It has to adhere to our branch naming guidelines. We do automatic check of the branch name during [**CI checks**](../devops/ci.md) in Azure Pipelines.

The title of the Pull Request has to start with the :simple-jira: Jira ticket number in **square brackets** like `[SNFL-1234]` followed by a **single whitespace**. The first letter of your title must be **capitalised**.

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

We have a [**CI environment**](../devops/ci.md) set up using [**Azure Pipelines :material-microsoft-azure-devops:**](https://learn.microsoft.com/de-de/azure/devops/pipelines/?view=azure-devops) to test pull requests. Our eyes can
probably review all of the items in this checklist, but if a project has
150 models, we can’t trust our feeble human brain to catch all errors.

When a PR is opened, the changes within the PR will be run and tested, with the
status reported back into the PR interface. Getting a green check that
the PR ran and passed the CI is the best fail safe to ensure there
aren’t breaking changes.

For further information regarding the specific CI checks see [**Continuous Integration**](../devops/ci.md).

<figure markdown>
![image](./assets/ci_checks.png){: style="width:800px"}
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

- [:simple-yaml: YAML Style](../style_guides/yaml.md)
- [:simple-python: Python Style](../style_guides/python.md)
- [data load tool (dlt) Style](../style_guides/dlt.md)

!!! tip

    If code in the PR is outside of the style guides, add a note in your
    review and link to the style guide to have it updated.

## :material-check: The connector has basic tests

Testing is crucial for reliable data ingestion. Our framework requires both **unit tests** for individual components and **integration tests** that validate the complete data flow from source to destination.

All connectors must include:

- **Unit Tests**: Test transformations, data parsing, and error handling
- **Integration Tests**: End-to-end validation using Prefect test deployments (prefix: `test_`)

Integration tests run automatically in the CI pipeline and must pass before PR approval. Results are visible in the [**Prefect UI**](http://20.8.105.126:4200/dashboard).

## :material-check: Code Comments and Documentation is added

If the change is doing something complex, adding documentation in the project is helpful for the same reasons the pull request description is important – the submitter will know more about the change now, when they are making it, than they will a year from now. Gotchas and intricacies of the **data ingestion logic** should be **explained when the pipeline implementation** is still fresh in the mind.

Code changes should include:

- **Inline code comments** explaining complex extraction or transformation logic
- **Docstrings** in Python functions describing parameters, return values, and side effects
- **Configuration documentation** in `prefect.yaml` files using clear comments and headers
- **Test coverage** (unit tests, integration tests, schema validation tests)

Additionally, depending on the change, adjustments to this [**documentation**](../index.md) in **MkDocs** may be required when new [**Data Sources :octicons-database-24:**](../integrations/data_sources.md) are added or CI/CD workflows are changed.

!!! info "Development Guidelines"
    Detailed development guidelines for documentation standards, testing requirements, and code quality will be defined and published in this documentation.

## :material-check: Code is DRY

The hardest part of reviewing another engineer's work is understanding the problem the person is trying to solve and ensuring that the way they structured their solution is actually the **best** way to solve the problem.

This is challenging! The solution presented may provide the correct results but it is your goal as the reviewer to make recommendations for the long term health of the project, as well.

!!! tip "You will often not get this 100% correct the first time (_#refactoring_)…"

    Keep in mind:

    1. **Does the engineer repeat code?**
        - Are there duplicated transformation functions that could be extracted into utility modules?
        - Does the work duplicate logic that already exists? (this requires a pretty broad understanding of the entire project)

    2. **Can reusable components be created?**
        - Should common extraction patterns be moved into shared **dlt sources** or **resources**?
        - Can configuration be centralized using **YAML anchors** or **environment variables** instead of hardcoding values?

    3. **Should parts of the code be pulled into utility functions or modules?**
        - Can helper functions from existing libraries (e.g., `dlt.helpers`, custom utility modules) be utilized?
        - Are there opportunities to leverage **dlt transformers** instead of duplicating transformation logic?

    4. **In a complex pipeline, can functions or classes be broken into smaller, testable components?**
        - Can the logic be used elsewhere in the project?
        - Would extracting it improve readability and maintainability?

## :material-check: Data Returns Expected Results

This should be self-evident: not only should a look at the code be taken, but also a look at the data. The ingested or transformed data should be validated to ensure it meets the requirements and adheres to the defined **data contracts**.

Verify that:

- **Schema validation** passes: Column names, data types, and structure match expectations
- **Data quality checks** succeed: No unexpected null values, duplicates, or constraint violations
- **Business rules** are enforced: Values fall within acceptable ranges and meet domain-specific requirements
- **Row counts and metrics** align with expectations: Data volume is consistent with source systems

Have a look into the respective **:simple-snowflake: Snowflake tables** in the appropriate database to inspect the actual data loaded by the pipeline. Use sample queries to validate data correctness and completeness.

!!! tip "Automated Data Contract Validation"
    Where possible, implement automated schema and data quality tests using tools like `dlt` schema validation, Great Expectations, or custom validation logic to catch issues early in the pipeline.

## :material-check: Identify and declare PII information

It's **really important** to spot _PII_(1) because that's the stuff that can reveal our personal details like names, addresses, or social security numbers. By finding and safeguarding PII, we keep our private info safe and make sure nobody messes with it without permission.
{ .annotate }

1. **Personally identifiable information** (_PII_) is any data that could potentially identify a specific individual.
We will develop a set of tools like **:material-domino-mask: Dynamic Data Masking** that allows us to encode or also make available this information in the various levels of our architecture according to need and requirement.

<!-- TODO! Link to masking.md to be updated as soon as the new instances in Google Cloud are available) -->
<!-- TODO! [**:material-domino-mask: Dynamic Data Masking**](../devops/masking.md) -->

## :material-check: Naming is clear and consistent

**Naming. Is. Hard.**

Getting naming right ensures that the submitter, along with other
analysts on the team, will be able to quickly incorporate changes into
their analysis.

!!! info
    Detailed development guidelines are currently being drawn up. Further details will be added here once they are available.
    Nevertheless, please observe the existing style guides.

!!! info
    If code in the PR is outside of the naming conventions, add a note in
    your review and link to the style guide to have it updated.

## Additional notes

!!! warning "Review Your Work First"
    Before requesting a review, double-check your own PR. Annotate complex code sections and flag any non-obvious trade-offs or design decisions. Document any assumptions about data formats, API behaviors, or infrastructure dependencies. This preempts reviewer questions and demonstrates ownership.

!!! tip Engage Actively with Reviewers
    Respond promptly to all reviewer comments, addressing every suggestion or question. If any out-of-scope issues are raised, document them and create follow-up tickets so nothing gets lost. Only merge when all feedback has been resolved and you’ve confirmed your changes are production ready and fully understood.
