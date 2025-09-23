Copy the structure below into your own individual ```profiles.yml``` on your local machine and enter your credentials.

```
douglas_datahub:
  outputs:
    dev:
      account: ub50861.west-europe.azure
      client_session_keep_alive: false
      database: CDW_DEV_DBT
      password: 
      role: DEV_TST_DBT
      schema: NNN
      threads: 1
      type: snowflake
      user: 
      warehouse: DEV_TST_DBT

    tst:
      account: ub50861.west-europe.azure
      client_session_keep_alive: false
      database: CDW_TST_DBT
      password: 
      role: DEV_TST_DBT
      schema: NNN
      threads: 1
      type: snowflake
      user: 
      warehouse: DEV_TST_DBT
  
  
  target: dev
```