"""Contains the Prefect blocks for the project."""

import base64
import logging
import os

from connectors.adtriba.blocks import S3CredentialsBlock
from connectors.funnel.blocks import SmtpCredentialsBlock
from prefect_docker import DockerRegistryCredentials
from prefect_gcp import GcpCredentials
from prefect_snowflake.credentials import SnowflakeCredentials
from prefect_snowflake.database import SnowflakeConnector
from pydantic import SecretStr

from prefect.blocks.system import Secret


def decode_private_key(env_var: str) -> str | None:
    """Decode base64 encoded private key from environment variable.

    Since multi-line secrets in Azure Pipelines are not correctly resolved in
    environment variables, an encrypted private key must be encoded.

    Args:
        env_var (str): Environment variable name with base64 encrypted private key.

    Returns:
        Optional[str]: Decrypted private key.

    """
    logger = logging.getLogger(__name__)

    base64_private_key = os.environ.get(env_var)

    if base64_private_key:
        return base64.b64decode(base64_private_key).decode("utf-8")
    logger.warning("%s environment variable is not set.", env_var)
    return None


################################################
#                                              #
#          SNOWFLAKE Prefect Loader            #
#                                              #
################################################

snowflake_credentials_prefect_loader_prd = SnowflakeCredentials(
    user="PREFECT",
    private_key=decode_private_key("PREFECT_SNOWFLAKE_PRIVATE_KEY"),
    private_key_passphrase=os.environ.get("PREFECT_SNOWFLAKE_PRIVATE_KEY_PASSPHRASE"),
    account="ub50861.west-europe.azure",
    role="S_PRD_PREFECT",
)

snowflake_credentials_prefect_loader_prd.save(
    name="snowflake-credentials-prefect-loader-prd",
    overwrite=True,
)

snowflake_credentials_prefect_loader_dev = SnowflakeCredentials(
    user="PREFECT",
    private_key=decode_private_key("PREFECT_SNOWFLAKE_PRIVATE_KEY"),
    private_key_passphrase=os.environ.get("PREFECT_SNOWFLAKE_PRIVATE_KEY_PASSPHRASE"),
    account="ub50861.west-europe.azure",
    role="S_DEV_PREFECT",
)

snowflake_credentials_prefect_loader_dev.save(
    name="snowflake-credentials-prefect-loader-dev",
    overwrite=True,
)

################################################
#                                              #
#          SNOWFLAKE Adjust Creative           #
#                                              #
################################################

snowflake_adjust_creative_connector_prd = SnowflakeConnector(
    database="STG_PRD",
    schema_="ADJUST",
    warehouse="LOADER_PRD",
    credentials=snowflake_credentials_prefect_loader_prd,
)

snowflake_adjust_creative_connector_dev = SnowflakeConnector(
    database="STG_DEV",
    schema_="ADJUST",
    warehouse="LOADER_DEV",
    credentials=snowflake_credentials_prefect_loader_dev,
)

snowflake_adjust_creative_connector_prd.save(
    name="snowflake-adjust-creative-connector-prd",
    overwrite=True,
)

snowflake_adjust_creative_connector_dev.save(
    name="snowflake-adjust-creative-connector-dev",
    overwrite=True,
)

adjust_api_token = Secret(value=SecretStr(os.environ.get("ADJUST_API_TOKEN")))
adjust_api_token.save(name="adjust-api-token", overwrite=True)

################################################
#                                              #
#          SNOWFLAKE Adobe Analytics           #
#                                              #
################################################

snowflake_adobe_analytics_connector_prd = SnowflakeConnector(
    database="STG_PRD",
    schema_="ADOBE_ANALYTICS",
    warehouse="LOADER_PRD",
    credentials=snowflake_credentials_prefect_loader_prd,
)

snowflake_adobe_analytics_connector_dev = SnowflakeConnector(
    database="STG_DEV",
    schema_="ADOBE_ANALYTICS",
    warehouse="LOADER_DEV",
    credentials=snowflake_credentials_prefect_loader_dev,
)

snowflake_adobe_analytics_connector_prd.save(
    name="snowflake-adobe-analytics-connector-prd",
    overwrite=True,
)

snowflake_adobe_analytics_connector_dev.save(
    name="snowflake-adobe-analytics-connector-dev",
    overwrite=True,
)

################################################
#                                              #
#       SNOWFLAKE Adobe Analytics (dlt)        #
#                                              #
################################################

snowflake_adobe_analytics_dlt_connector_prd = SnowflakeConnector(
    database="STG_PRD",
    schema_="ADOBE_ANALYTICS_DLT",
    warehouse="LOADER_PRD",
    credentials=snowflake_credentials_prefect_loader_prd,
)

snowflake_adobe_analytics_dlt_connector_dev = SnowflakeConnector(
    database="STG_DEV",
    schema_="ADOBE_ANALYTICS_DLT",
    warehouse="LOADER_DEV",
    credentials=snowflake_credentials_prefect_loader_dev,
)

snowflake_adobe_analytics_dlt_connector_prd.save(
    name="snowflake-adobe-analytics-dlt-connector-prd",
    overwrite=True,
)

snowflake_adobe_analytics_dlt_connector_dev.save(
    name="snowflake-adobe-analytics-dlt-connector-dev",
    overwrite=True,
)

################################################
#                                              #
#          SNOWFLAKE Solr Order Metrics        #
#                                              #
################################################
snowflake_solr_metrics_connector_prd = SnowflakeConnector(
    database="DATA_SUPPLY_PRD",
    schema="SEARCH",
    warehouse="LOADER_PRD",
    credentials=snowflake_credentials_prefect_loader_prd,
)

snowflake_solr_metrics_connector_qa = SnowflakeConnector(
    database="DATA_SUPPLY_QA",
    schema="SEARCH",
    warehouse="LOADER_DEV",
    credentials=snowflake_credentials_prefect_loader_dev,
)

snowflake_solr_metrics_connector_prd.save(
    name="snowflake-solr-metrics-connector-prd",
    overwrite=True,
)

snowflake_solr_metrics_connector_qa.save(
    name="snowflake-solr-metrics-connector-qa",
    overwrite=True,
)


################################################
#                                              #
#        SNOWFLAKE Message Broker (dlt)        #
#                                              #
################################################

snowflake_message_broker_dlt_connector_prd = SnowflakeConnector(
    database="STG_PRD",
    schema_="MESSAGE_BROKER_DLT",
    warehouse="LOADER_PRD",
    credentials=snowflake_credentials_prefect_loader_prd,
)

snowflake_message_broker_dlt_connector_dev = SnowflakeConnector(
    database="STG_DEV",
    schema_="MESSAGE_BROKER_DLT",
    warehouse="LOADER_DEV",
    credentials=snowflake_credentials_prefect_loader_dev,
)

snowflake_message_broker_dlt_connector_prd.save(
    name="snowflake-message-broker-dlt-connector-prd",
    overwrite=True,
)

snowflake_message_broker_dlt_connector_dev.save(
    name="snowflake-message-broker-dlt-connector-dev",
    overwrite=True,
)

################################################
#                                              #
#           SNOWFLAKE Message Broker           #
#                                              #
################################################

snowflake_message_broker_connector_prd = SnowflakeConnector(
    database="STG_PRD",
    schema_="MESSAGE_BROKER",
    warehouse="LOADER_PRD",
    credentials=snowflake_credentials_prefect_loader_prd,
)

snowflake_message_broker_connector_dev = SnowflakeConnector(
    database="STG_DEV",
    schema_="MESSAGE_BROKER",
    warehouse="LOADER_DEV",
    credentials=snowflake_credentials_prefect_loader_dev,
)

snowflake_message_broker_connector_prd.save(
    name="snowflake-message-broker-connector-prd",
    overwrite=True,
)

snowflake_message_broker_connector_dev.save(
    name="snowflake-message-broker-connector-dev",
    overwrite=True,
)

################################################
#                                              #
#               SNOWFLAKE Emarsys              #
#                                              #
################################################

emarsys_countries = [
    "DE",
    "IT",
    "NL",
    "CH",
    "AT",
    "BE",
    "FR",
    "CZ",
    "SK",
    "PL",
    "ES",
    "LT",
    "HU",
]

for country in emarsys_countries:
    for env in ["prd", "dev"]:
        SnowflakeConnector(
            database=f"STG_{env.upper()}",
            schema_=f"BIGQUERY_EMARSYS_{country}",
            warehouse=f"LOADER_{env.upper()}",
            credentials=snowflake_credentials_prefect_loader_prd
            if env == "prd"
            else snowflake_credentials_prefect_loader_dev,
        ).save(
            name=f"snowflake-emarsys-{country.lower()}-connector-{env}",
            overwrite=True,
        )

################################################
#                                              #
#               BIGQUERY Emarsys               #
#                                              #
################################################

for country in emarsys_countries:
    bigquery_env_var_prefix = "BIGQUERY_EMARSYS"
    bigquery_project_id = os.environ.get(
        f"{bigquery_env_var_prefix}_{country}_PROJECT_ID",
    )

    bigquery_emarsys_service_account_info = {
        "type": "service_account",
        "project_id": bigquery_project_id,
        "private_key_id": os.environ.get(
            f"{bigquery_env_var_prefix}{country}_PRIVATE_KEY_ID",
        ),
        "private_key": decode_private_key(
            f"{bigquery_env_var_prefix}_{country}_PRIVATE_KEY",
        ),
        "client_email": f"snowflake@{bigquery_project_id}.iam.gserviceaccount.com",
        "client_id": os.environ.get(f"{bigquery_env_var_prefix}_{country}_CLIENT_ID"),
        "auth_uri": "https://accounts.google.com/o/oauth2/auth",
        "token_uri": "https://oauth2.googleapis.com/token",
        "auth_provider_x509_cert_url": "https://www.googleapis.com/oauth2/v1/certs",
        "client_x509_cert_url": f"https://www.googleapis.com/robot/v1/metadata/x509/snowflake%40{bigquery_project_id}.iam.gserviceaccount.com",
        "universe_domain": "googleapis.com",
    }

    GcpCredentials(
        service_account_info=bigquery_emarsys_service_account_info,
    ).save(
        name=f"bigquery-emarsys-{country.lower()}-connector-prd",
        overwrite=True,
    )

################################################
#                                              #
#               GCS Message Broker             #
#                                              #
################################################

message_broker_env_var_prefix = "GCS_MESSAGE_BROKER"
gcs_message_broker_username = os.environ.get(
    f"{message_broker_env_var_prefix}_USERNAME",
)
gcs_message_broker_project_id = os.environ.get(
    f"{message_broker_env_var_prefix}_PROJECT_ID",
)

gcs_message_broker_service_account_info = {
    "type": "service_account",
    "project_id": gcs_message_broker_project_id,
    "private_key_id": os.environ.get(
        f"{message_broker_env_var_prefix}_PRIVATE_KEY_ID",
    ),
    "private_key": decode_private_key(f"{message_broker_env_var_prefix}_PRIVATE_KEY"),
    "client_email": (
        f"{gcs_message_broker_username}@{gcs_message_broker_project_id}.iam.gserviceaccount.com"
    ),
    "client_id": os.environ.get(f"{message_broker_env_var_prefix}_CLIENT_ID"),
    "auth_uri": "https://accounts.google.com/o/oauth2/auth",
    "token_uri": "https://oauth2.googleapis.com/token",
    "auth_provider_x509_cert_url": "https://www.googleapis.com/oauth2/v1/certs",
    "client_x509_cert_url": f"https://www.googleapis.com/robot/v1/metadata/x509/snowflake%40{gcs_message_broker_project_id}.iam.gserviceaccount.com",
    "universe_domain": "googleapis.com",
}

GcpCredentials(
    service_account_info=gcs_message_broker_service_account_info,
).save(
    name="gcs-message-broker-connector-prd",
    overwrite=True,
)

################################################
#                                              #
#               GCS Adobe Analytics            #
#                                              #
################################################

adobe_analytics_env_var_prefix = "GCS_ADOBE_ANALYTICS"
gcs_adobe_analytics_username = os.environ.get(
    f"{adobe_analytics_env_var_prefix}_USERNAME",
)
gcs_adobe_analytics_project_id = os.environ.get(
    f"{adobe_analytics_env_var_prefix}_PROJECT_ID",
)

gcs_adobe_analytics_service_account_info = {
    "type": "service_account",
    "project_id": gcs_adobe_analytics_project_id,
    "private_key_id": os.environ.get(
        f"{adobe_analytics_env_var_prefix}_PRIVATE_KEY_ID",
    ),
    "private_key": decode_private_key(f"{adobe_analytics_env_var_prefix}_PRIVATE_KEY"),
    "client_email": (
        f"{gcs_adobe_analytics_username}@{gcs_adobe_analytics_project_id}.iam.gserviceaccount.com"
    ),
    "client_id": os.environ.get(f"{adobe_analytics_env_var_prefix}_CLIENT_ID"),
    "auth_uri": "https://accounts.google.com/o/oauth2/auth",
    "token_uri": "https://oauth2.googleapis.com/token",
    "auth_provider_x509_cert_url": "https://www.googleapis.com/oauth2/v1/certs",
    "client_x509_cert_url": f"https://www.googleapis.com/robot/v1/metadata/x509/snowflake%40{gcs_adobe_analytics_project_id}.iam.gserviceaccount.com",
    "universe_domain": "googleapis.com",
}

GcpCredentials(
    service_account_info=gcs_adobe_analytics_service_account_info,
).save(
    name="gcs-adobe-analytics-connector-prd",
    overwrite=True,
)

################################################
#                                              #
#          SNOWFLAKE Tagetik Connector         #
#                                              #
################################################

snowflake_tagetik_connector_dev = SnowflakeConnector(
    database="STG_DEV",
    warehouse="LOADER_DEV",
    schema_="TAGETIK",
    credentials=snowflake_credentials_prefect_loader_dev,
)

snowflake_tagetik_connector_dev.save(
    name="snowflake-tagetik-connector-dev",
    overwrite=True,
)

snowflake_tagetik_connector_prd = SnowflakeConnector(
    database="STG_PRD",
    warehouse="LOADER_PRD",
    schema_="TAGETIK",
    credentials=snowflake_credentials_prefect_loader_prd,
)

snowflake_tagetik_connector_prd.save(
    name="snowflake-tagetik-connector-prd",
    overwrite=True,
)

################################################
#                                              #
#          SNOWFLAKE Zenloop Connector         #
#                                              #
################################################

snowflake_zenloop_connector_dev = SnowflakeConnector(
    database="STG_DEV",
    warehouse="LOADER_DEV",
    schema_="ZENLOOP_DATA",
    credentials=snowflake_credentials_prefect_loader_dev,
)

snowflake_zenloop_connector_dev.save(
    name="snowflake-zenloop-connector-dev",
    overwrite=True,
)

snowflake_zenloop_connector_prd = SnowflakeConnector(
    database="STG_PRD",
    warehouse="LOADER_PRD",
    schema_="ZENLOOP_DATA",
    credentials=snowflake_credentials_prefect_loader_prd,
)

snowflake_zenloop_connector_prd.save(
    name="snowflake-zenloop-connector-prd",
    overwrite=True,
)


################################################
#                                              #
#   SEO Cost Data to Funnel Export Credentials #
#                                              #
################################################

snowflake_credentials_send_cost_to_funnel_prd = SnowflakeCredentials(
    user="PREFECT",
    private_key=decode_private_key("PREFECT_SNOWFLAKE_PRIVATE_KEY"),
    private_key_passphrase=os.environ.get("PREFECT_SNOWFLAKE_PRIVATE_KEY_PASSPHRASE"),
    account="ub50861.west-europe.azure",
    role="S_SEND_SEO_COST_MAIL_TO_FUNNEL",
)

snowflake_credentials_send_cost_to_funnel_prd.save(
    name="snowflake-credentials-send-cost-to-funnel-prd",
    overwrite=True,
)

snowflake_send_cost_to_funnel_prd = SnowflakeConnector(
    database="STG_PRD",
    warehouse="DATA_SUPPLY_PRD",
    schema_="X_EXCEL",
    credentials=snowflake_credentials_send_cost_to_funnel_prd,
)

snowflake_send_cost_to_funnel_prd.save(
    name="snowflake-send-costs-to-funnel-prd",
    overwrite=True,
)

smtp_credentials = SmtpCredentialsBlock(
    smtp_sender_email=os.environ.get("SMTP_SENDER_EMAIL_FUNNEL", ""),
    smtp_seo_costs_receiver_email=os.environ.get("SMTP_SEO_COSTS_EMAIL_FUNNEL", ""),
    smtp_password=SecretStr(os.environ.get("SMTP_PASSWORD_FUNNEL", "")),
    smtp_server=os.environ.get("SMTP_SERVER_FUNNEL", ""),
    smtp_crm_receivers_mapping={
        "sms": os.environ.get("SMTP_CRM_CHANNEL_EMAIL_SMS_FUNNEL", ""),
        "email": os.environ.get("SMTP_CRM_CHANNEL_EMAIL_EMAIL_FUNNEL", ""),
        "push": os.environ.get("SMTP_CRM_CHANNEL_EMAIL_PUSH_FUNNEL", ""),
        "inbox": os.environ.get("SMTP_CRM_CHANNEL_EMAIL_INBOX_FUNNEL", ""),
    },
)

smtp_credentials.save(name="smtp-credentials", overwrite=True)

################################################
#                                              #
#          Snowflake Adtriba Connector         #
#                                              #
################################################

snowflake_adtriba_connector_prd = SnowflakeConnector(
    database="CDW_PRD",
    warehouse="LOADER_PRD",
    schema_="ADTRIBA",
    credentials=snowflake_credentials_prefect_loader_prd,
)

snowflake_adtriba_connector_dev = SnowflakeConnector(
    database="CDW_QA",
    warehouse="LOADER_DEV",
    schema_="ADTRIBA",
    credentials=snowflake_credentials_prefect_loader_dev,
)

snowflake_adtriba_connector_dev.save(
    name="snowflake-adtriba-connector-dev",
    overwrite=True,
)

snowflake_adtriba_connector_prd.save(
    name="snowflake-adtriba-connector-prd",
    overwrite=True,
)

adtriba_s3_credentials = S3CredentialsBlock(
    s3_key_id=os.environ.get("ADTRIBA_S3_KEY_ID"),
    s3_secret_key=SecretStr(os.environ.get("ADTRIBA_S3_SECRET_KEY")),
)

adtriba_s3_credentials.save(name="adtriba-s3-credentials", overwrite=True)


################################################
#                                              #
#          SNOWFLAKE Criteo Connector         #
#                                              #
################################################

snowflake_criteo_connector_dev = SnowflakeConnector(
    database="STG_DEV",
    warehouse="LOADER_DEV",
    schema_="CRITEO",
    credentials=snowflake_credentials_prefect_loader_dev,
)

snowflake_criteo_connector_dev.save(
    name="snowflake-criteo-connector-dev",
    overwrite=True,
)

snowflake_criteo_connector_prd = SnowflakeConnector(
    database="STG_PRD",
    warehouse="LOADER_PRD",
    schema_="CRITEO",
    credentials=snowflake_credentials_prefect_loader_prd,
)

snowflake_criteo_connector_prd.save(
    name="snowflake-criteo-connector-prd",
    overwrite=True,
)

################################################
#                                              #
#               Other Credentials              #
#                                              #
################################################

docker_registry_credentials = DockerRegistryCredentials(
    username=os.environ.get("PREFECT_ACR_USER"),
    password=SecretStr(os.environ.get("PREFECT_ACR_PASSWORD")),
    registry_url=os.environ.get("PREFECT_ACR_REPO_URL"),
)
docker_gar_credentials = DockerRegistryCredentials(
    username="_json_key",
    password=SecretStr(decode_private_key("PREFECT_GAR_SERVICE_ACCOUNT_JSON")),
    registry_url=os.environ.get("PREFECT_GAR_REPO_URL"),
)
azure_devops_pat = Secret(value=SecretStr(os.environ.get("AZURE_DEVOPS_PAT")))
swa_token_douglas_datahub_elementary = Secret(
    value=SecretStr(os.environ.get("SWA_TOKEN_DOUGLAS_DATAHUB_ELEMENTARY")),
)
slack_webhook_test = Secret(value=SecretStr(os.environ.get("SLACKWEBHOOKTEST")))
slack_webhook_prd = Secret(value=SecretStr(os.environ.get("SLACKWEBHOOKPRD")))
slack_webhook_adtriba = Secret(value=SecretStr(os.environ.get("SLACKWEBHOOKADTRIBA")))
azure_adobe_analytics_sas_token = Secret(
    value=SecretStr(os.environ.get("AZURE_ADOBE_ANALYTICS_SAS_TOKEN")),
)
google_maps_api_key = Secret(value=SecretStr(os.environ.get("GOOGLE_MAPS_API_KEY")))
azure_snowflake_export_p1_sas_token = Secret(
    value=SecretStr(os.environ.get("AZURE_SNOWFLAKE_EXPORT_P1_SAS_TOKEN")),
)
azure_snowflake_export_s1_sas_token = Secret(
    value=SecretStr(os.environ.get("AZURE_SNOWFLAKE_EXPORT_S1_SAS_TOKEN")),
)
docker_registry_credentials.save(name="azure-container-registry", overwrite=True)
docker_gar_credentials.save(name="google-artifact-registry", overwrite=True)
azure_devops_pat.save(name="azure-devops-pat", overwrite=True)
swa_token_douglas_datahub_elementary.save(
    name="swa-token-douglas-datahub-elementary",
    overwrite=True,
)
slack_webhook_test.save(name="slack-webhook-test", overwrite=True)
slack_webhook_prd.save(name="slack-webhook-prd", overwrite=True)
slack_webhook_adtriba.save(name="slack-webhook-adtriba", overwrite=True)
azure_adobe_analytics_sas_token.save(
    name="azure-adobe-analytics-sas-token",
    overwrite=True,
)
google_maps_api_key.save(name="google-maps-api-key", overwrite=True)
azure_snowflake_export_p1_sas_token.save(
    name="azure-snowflake-export-p1-sas-token",
    overwrite=True,
)
azure_snowflake_export_s1_sas_token.save(
    name="azure-snowflake-export-s1-sas-token",
    overwrite=True,
)

tagetik_api_key = Secret(value=SecretStr(os.environ.get("TAGETIK_API_KEY_DEV")))

tagetik_api_key.save(name="tagetik-api-key-dev", overwrite=True)

tagetik_api_key = Secret(value=SecretStr(os.environ.get("TAGETIK_API_KEY_PROD")))

tagetik_api_key.save(name="tagetik-api-key-prod", overwrite=True)

zenloop_api_key = Secret(value=SecretStr(os.environ.get("ZENLOOP_API_KEY")))

zenloop_api_key.save(name="zenloop-api-key", overwrite=True)

criteo_api_key = Secret(value=SecretStr(os.environ.get("CRITEO_API_KEY")))

criteo_api_key.save(name="criteo-api-key", overwrite=True)
