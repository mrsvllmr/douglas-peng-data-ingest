"""Domain models and address processing logic for the geocoding connector."""

from dataclasses import dataclass

from api import fetch_geocoding_data

from prefect import get_run_logger
from prefect.blocks.system import Secret


@dataclass
class Address:
    """Store address with identifiers used for geocoding."""

    country_nr: int
    company_nr: int
    store_nr: int
    infos: str


@dataclass
class GeocodingResult:
    """Geocoding result containing coordinates for a store address."""

    country_nr: int
    company_nr: int
    store_nr: int
    lat: float
    lng: float


def process_addresses(addresses: list[Address]) -> list[GeocodingResult]:
    """Process a list of addresses by fetching geocoding data for each.

    Args:
        addresses (list of Address): A list of Address objects.

    Returns:
        list of GeocodingResult: A list of GeocodingResult objects, including
            latitude and longitude.

    """
    # Load the API key
    s = Secret.load("google-maps-api-key")
    api_key = s.get()

    logger = get_run_logger()

    results = []
    for address in addresses:
        geo_data = fetch_geocoding_data.fn(address.infos, api_key)

        if "error" in geo_data:
            logger.warning(
                "Skipping address %s due to geocoding error: %s",
                address,
                geo_data["error"],
            )
            continue

        # Log successful processing
        logger.info("Successfully processed address %s", address)

        results.append(
            GeocodingResult(
                country_nr=address.country_nr,
                company_nr=address.company_nr,
                store_nr=address.store_nr,
                lat=geo_data["lat"],
                lng=geo_data["lng"],
            ),
        )

    return results
