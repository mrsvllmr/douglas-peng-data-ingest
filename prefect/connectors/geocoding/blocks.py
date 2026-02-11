"""Contains the Prefect blocks for Geocoding connector."""

import os

from pydantic import SecretStr

from prefect.blocks.system import Secret
from prefect.settings import PREFECT_API_URL

google_maps_api_key = Secret(value=SecretStr(os.environ.get("GOOGLE_MAPS_API_KEY")))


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
google_maps_api_key.save(name="google-maps-api-key", overwrite=True)
