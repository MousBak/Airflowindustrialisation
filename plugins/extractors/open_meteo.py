import logging
import requests

logger = logging.getLogger(__name__)

CITIES = {
    "Paris": {"latitude": 48.8566, "longitude": 2.3522},
    "London": {"latitude": 51.5074, "longitude": -0.1278},
    "New York": {"latitude": 40.7128, "longitude": -74.0060},
}

API_URL = "https://api.open-meteo.com/v1/forecast"

HOURLY_VARS = [
    "temperature_2m",
    "relative_humidity_2m",
    "wind_speed_10m",
    "precipitation",
]


def fetch_weather(city: str, execution_date: str) -> dict:
    coords = CITIES.get(city)
    if not coords:
        raise ValueError(f"Unknown city: {city}")

    params = {
        "latitude": coords["latitude"],
        "longitude": coords["longitude"],
        "hourly": ",".join(HOURLY_VARS),
        "start_date": execution_date,
        "end_date": execution_date,
        "timezone": "UTC",
    }

    logger.info("Fetching weather for %s on %s", city, execution_date)
    response = requests.get(API_URL, params=params, timeout=30)
    response.raise_for_status()

    data = response.json()
    logger.info("Received %d hourly records for %s", len(data.get("hourly", {}).get("time", [])), city)
    return data
