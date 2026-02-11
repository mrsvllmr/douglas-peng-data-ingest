"""Contains the Prefect blocks for the project."""

import base64
import logging
import os

from prefect_docker import DockerRegistryCredentials
from pydantic import SecretStr

from prefect.settings import PREFECT_API_URL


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


# Register blocks based on their environment scope
if any(
    uri in PREFECT_API_URL.value()
    for uri in ["localhost", "prefect-dev", "prefect-stg"]
):
    # Currently no dev/stg only secret implemented
    pass
else:
    # Currently no prd only secret implemented
    pass

# Register environment independent blocks
docker_registry_credentials.save(name="azure-container-registry", overwrite=True)
docker_gar_credentials.save(name="google-artifact-registry", overwrite=True)
