"""Contains queries for seo costs delivery."""

SEO_COSTS_QUERY = """
--emulate cdw_emkt_prd.x_date.date_

WITH calendar_dates AS (
    SELECT TO_DATE('2021-12-31','YYYY-MM-DD') AS start_date,
    seq1() AS sl,
    ROW_NUMBER() OVER(ORDER BY sl) AS row_numbers,
    DATEADD(DAY, row_numbers, start_date) AS calendar_date
    FROM TABLE(GENERATOR(rowcount => 7305))
)
, calendar as (
SELECT
    calendar_date AS DATE
    ,YEAR(calendar_date) AS YEAR
    ,MONTH(calendar_date) AS MONTH
    ,DAY(calendar_date) AS DAY
    ,DAY(LAST_DAY(calendar_date)) AS number_of_days
FROM calendar_dates)

, seo_costs as (
    select *
    from STG_PRD.X_EXCEL.seo_costs
    WHERE "entity" IN ('Douglas', 'Nocibe')

    -- avoid duplicates in the input table
    qualify row_number() over (
        partition by "country", "year", "month" order by "cost_euro" desc
    ) = 1
)
--join by month and year and distribute costs
, base AS (
    select
        date_from_parts(cal.year, cal.month, cal.day) AS "date_",
        "entity",
        sc."country",
        'SEO' AS "channel",
        sc."cost_euro" / cal.number_of_days AS "cost_euro"
    FROM seo_costs sc
    LEFT JOIN calendar cal ON cal.year = sc."year"
    AND cal.month = sc."month"
)
SELECT
    'Douglas' AS Brand,
    "country" AS Country,
    TO_CHAR("date_", 'MM/DD/YYYY') AS "Date",
    'SEO - Non-Brand' AS Channel,
    'EUR' AS Currency,
    "cost_euro" AS Cost,
    TO_CHAR("date_", 'YYYYMM') AS YearMonth,
    TO_CHAR("date_", 'YYYY') AS Year,
    TO_CHAR("date_", 'MM') AS Month
FROM base
WHERE "date_" >= DATEADD(month, -1, TO_DATE('{start_date}', 'YYYY-MM-DD'))
ORDER BY "date_" DESC
"""


CRM_CAMPAIGN_QUERY = """
SELECT
    country_cd AS country,
    CAST(campaign_dt AS DATE) AS date,
    campaign_channel AS channel,
    campaign_name,
    SUM(receivers) AS receivers,
    SUM(openers) AS openers,
    SUM(clickers) AS clickers,
    SUM(purchases) AS purchase,
    SUM(turnover) AS revenue
FROM dm_crm_prd.rep.campaign_emarsys__matrix
WHERE CAST(campaign_dt AS DATE) >= DATEADD(
    month, -1, TO_DATE('{start_date}','YYYY-MM-DD'))
GROUP BY ALL
"""
