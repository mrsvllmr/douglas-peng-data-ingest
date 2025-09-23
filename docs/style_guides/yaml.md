# :simple-yaml: YAML-Conventions

When structuring the :simple-yaml: YAML [**configuration files**](https://docs.getdbt.com/reference/configs-and-properties) in a
:simple-dbt: dbt project, it is important to find the right balance between
centralization and file size, to make it as easy as possible to find certain configurations.
It should be noted that the top level YAML files (`dbt_project.yml`, `packages.yml`)
must have a specific name and location, while the files with the `source` and `models` directories must be named
can be named, stored and organized as desired.

It's the internal content that matters here. As with many other aspects of the
structuring of our dbt project, consistency, a clear intent thorough documentation of how and why you're
you are doing what you are doing are most important.

- **✅ Configs ineach folder**: One `_[directory]__models.yml` per directory in our
    `models` folder, which configures all models in this directory.
    For `source` folders we additionally add a `_[directory]__sources.yml` per directory.

    - The leading underscore (`_`) ensures that our YAML files are sorted to the beginning
      of each folder, so that they can be asily separated from your models.
    - Although YAML files do not require unique names like SQL model files, but by
      specifying the directory (instead of simply `_sources.yml` in each folder) we can
      find the correct file faster.
    - If you want to use [`doc()`](https://docs.getdbt.com/reference/dbt-jinja-functions/doc)
      blocks we recommend to use the same pattern and create a `_[directory]__docs.md`
      file for each directory which contains all doc blocks for this folder with models.

- **✅ Cascading configs**: Use our `dbt_project.yml` to specify default configurations
  at the directory level. Use the well-organized folder structure that we have already
  created to define the basic **schemas** and **materializations** and use the cascading
  scope priority of dbt to define variations of it.

    Define, for example, as described below, that maps are materialized by default
    as tables, define separate schemas for separate subfolders, and any models that
    need to use incremental materialization can be defined at the model level.

    ``` yaml
        -- dbt_project.yml (just an example, not actual config)

        models:
          +on_schema_change: "fail"
          douglas_datahub:
            stg:
              +database: |
                {%- if target.name == "prd" -%} stg_prd
                {%- elif target.name == "qa" -%} stg_qa
                {%- endif -%}
              +materialized: view
            dl:
              +materialized: ephemeral
            cdw:
              +materialized: table
              finance:
                +schema: finance
              marketing:
                +schema: marketing
    ```


- **❌ `config` each project**: Some people put all their `source` and `models` YAML files
    into one file. While you can technically possible, it makes it much harder to find
    specific configurations within that file. We recommend balance these two aspects.

- 💥 `config` **each model.** At the other end of the spectrum there are
    people who prefer to create one YAML file per model.
    This is less problematic than a single monolithic
    file, because you can quickly search for files, know exactly where certain
    certain configurations are present, models without `config` (and thus
    thus without tests) can be recognized by a look into the file tree
    and has many other advantages. In our opinion the
    additional files, tabs and windows that are created,
    copied, pasted, closed, opened and managed, leads to a slower development experience, which outweighs the
    advantages. Defining the configuration per directory
    is the most balanced approach for most projects, but if you have
    compelling reasons for using per-model configuration, there are definitely some great projects that follow this
    paradigm.