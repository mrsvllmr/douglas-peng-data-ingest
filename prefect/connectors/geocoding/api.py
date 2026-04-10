"""Prefect task for fetching geocoding data from the Google Maps API."""

import requests

from prefect import task


@task(retries=3, retry_delay_seconds=10)
def fetch_geocoding_data(address: str, api_key: str) -> dict:
    """Fetch geocoding data for a given address using the Google Maps API.

    Args:
        address (str): The address for which geocoding data is to be fetched.
        api_key (str): The API key for authentication.

    Returns:
        dict: A dictionary containing latitude and longitude, or error details
            in case of failure.

    """
    url = f"https://maps.googleapis.com/maps/api/geocode/json?address={address}&key={api_key}"

    try:
        response = requests.get(url, timeout=20)
        response.raise_for_status()
        data = response.json()
    except requests.exceptions.RequestException as e:
        return {"error": "request_failed", "details": str(e)}

    if data.get("results"):
        location = data["results"][0]["geometry"]["location"]
        return {"lat": location["lat"], "lng": location["lng"]}
    return {"error": "no_results"}
