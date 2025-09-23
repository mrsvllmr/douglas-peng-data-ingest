"""SQL queries for the Adtriba offline and online conversion data deliveries."""

ONLINE_QUERY = """
select
    cast(CONVERT_TIMEZONE('UTC', 'Europe/Berlin', order_created_ts) as date) as date,
    country_cd as country,
    CASE
        WHEN country_cd = 'FR' THEN 'Nocibe'
        ELSE 'Douglas'
    END as brand,
    'Transaction' as conversion_name,
    currency_iso_cd as currency,
    count(distinct order_id) as total_transactions,
    sum(position_gross_amt) - sum(position_tax_amt) as total_revenue
from {database}.SALES.CDW_SALES__FCT_SALES
where
    date = cast('{dt}' as date)
    and is_ecom = true
    and country_cd in ('DE', 'AT', 'CH', 'IT', 'NL', 'PL', 'BE', 'ES',
    'BG', 'CZ', 'HR', 'HU', 'LT', 'PT', 'RO', 'SI', 'SK', 'EE', 'LV', 'FR')
group by all;
"""

OFFLINE_QUERY = """
select
    cast(CONVERT_TIMEZONE('UTC', 'Europe/Berlin', order_created_ts) as date) as date,
    country_cd as country,
    CASE
        WHEN country_cd = 'FR' THEN 'Nocibe'
        ELSE 'Douglas'
    END as brand,
    'store_sales' as conversion_event,
    currency_iso_cd as currency,
    count(distinct order_id) as conversions,
    sum(position_gross_amt) - sum(position_tax_amt) as revenue
from {database}.SALES.CDW_SALES__FCT_SALES
where
    date = cast('{dt}' as date)
    and is_ecom = false
    and country_cd in ('DE', 'AT', 'CH', 'IT', 'NL', 'PL', 'BE', 'ES', 'FR')
group by all;
"""
