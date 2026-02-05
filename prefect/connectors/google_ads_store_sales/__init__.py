"""Google Ads Store Sales Connector.

This connector extracts store sales transaction data from Snowflake and uploads
it to Google Ads API for offline conversion tracking. It supports country-specific
Google Ads Manager Accounts routing.

Note:
    PII fields (email, names, phone numbers) are already SHA-256 hashed in the
    Snowflake source table and are passed through directly to the API.

"""
