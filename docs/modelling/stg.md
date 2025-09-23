# :fontawesome-solid-bucket: STAGING Layer (`STG`)

## Manual imports/uploads
We have created a dedicated schema in **:simple-snowflake: Snowflake** staging databases `STG_PRD` and `STG_DEV` for **manually importing** or **uploading** data: `MANUAL_IMPORT`.

This schema is intended for _temporary_ or _ad-hoc_ data uploads that need to be processed or analyzed – like "_too big_" `dbt seeds` ([:simple-dbt: docs](https://docs.getdbt.com/docs/build/seeds)).

Data can only be uploaded to/altered in tables using the role `F_DEVELOPER` (inheriting role `A_DEV_STG_IMPORT_RW`) – e.g. via loading data using the web interface Snowsight UI ([:simple-snowflake: docs](https://docs.snowflake.com/en/user-guide/data-load-web-ui)).