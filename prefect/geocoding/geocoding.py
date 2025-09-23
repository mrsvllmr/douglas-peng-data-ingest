import logging
from dataclasses import dataclass
from typing import List
from api import fetch_geocoding_data
from prefect.blocks.system import Secret
from prefect import get_run_logger



@dataclass
class Address:
    country_nr: int
    company_nr: int
    store_nr: int
    infos: str

@dataclass
class GeocodingResult:
    country_nr: int
    company_nr: int
    store_nr: int
    lat: float
    lng: float

def process_addresses(addresses: List[Address]) -> List[GeocodingResult]:
    """
    Processes a list of addresses by fetching geocoding data for each

    Args:
        addresses (list of Address): A list of Address objects

    Returns:
        list of GeocodingResult: A list of GeocodingResult objects, including latitude and longitude
    """

    # Load the API key
    s = Secret.load("google-maps-api-key")
    API_KEY = s.get()

    # Logging-Konfiguration
    logging = get_run_logger()

    results = []
    for address in addresses:
        geo_data = fetch_geocoding_data.fn(address.infos, API_KEY)

        if "error" in geo_data:
            logging.warning(f"Skipping address {address} due to geocoding error: {geo_data['error']}")
            continue

        # Log successful processing
        logging.info(f"Successfully processed address {address}")

        results.append(GeocodingResult(
            country_nr=address.country_nr,
            company_nr=address.company_nr,
            store_nr=address.store_nr,
            lat=geo_data["lat"],
            lng=geo_data["lng"]
        ))
    
    return results
