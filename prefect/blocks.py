"""Contains the Prefect blocks for the project."""

import os

from prefect_docker import DockerRegistryCredentials
from pydantic import SecretStr
from secret_manager import decode_secret

from prefect.settings import PREFECT_API_URL

docker_registry_credentials = DockerRegistryCredentials(
    username=os.environ.get("PREFECT_ACR_USER"),
    password=SecretStr(os.environ.get("PREFECT_ACR_PASSWORD")),
    registry_url=os.environ.get("PREFECT_ACR_REPO_URL"),
)

docker_gar_credentials = DockerRegistryCredentials(
    username="_json_key",
    password=SecretStr(decode_secret("PREFECT_GAR_SERVICE_ACCOUNT")),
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
