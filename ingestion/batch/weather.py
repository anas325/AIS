"""Load marine weather forecasts (Open-Meteo Marine API) into bronze/weather_marine.

One record per location per run: the full hourly forecast response as received, plus the
requested coordinates. Locations come from the latest bronze/ports_wpi snapshot (run
ports.py first), or from WEATHER_LOCATIONS.

Usage:  uv run python ingestion/batch/weather.py

Config (env):
    WEATHER_LOCATIONS        JSON [{"id": "rotterdam", "lat": 51.95, "lon": 4.05}, ...];
                             overrides the WPI lookup
    WEATHER_HARBOR_SIZES     default "Large" (comma-separated: Large,Medium,Small,Very Small)
    WEATHER_MAX_LOCATIONS    default 100
    WEATHER_FORECAST_DAYS    default 7 (API max for this endpoint is 16)
    WEATHER_BATCH_SIZE       coordinates per request, default 50
    OPEN_METEO_MARINE_URL    default https://marine-api.open-meteo.com/v1/marine
"""

import json
import logging
import os
import time
from datetime import UTC, datetime
from typing import Iterator

import httpx

import common

log = logging.getLogger("ais.batch.weather")

DEFAULT_URL = "https://marine-api.open-meteo.com/v1/marine"
HOURLY = [
    "wave_height",
    "wave_direction",
    "wave_period",
    "swell_wave_height",
    "swell_wave_direction",
    "swell_wave_period",
    "wind_wave_height",
    "ocean_current_velocity",
    "ocean_current_direction",
    "sea_surface_temperature",
]


def select_locations(ports: list[dict], sizes: set[str], limit: int) -> list[dict]:
    """Pick ports by harbour size that have coordinates; stable order by WPI number."""
    locs = []
    for p in ports:
        if p.get("Harbor_Size") not in sizes:
            continue
        lat, lon, number = p.get("Latitude"), p.get("Longitude"), p.get("World_Port_Index_Number")
        if lat is None or lon is None or number is None:
            continue
        locs.append({"id": str(int(number)), "lat": float(lat), "lon": float(lon)})
    locs.sort(key=lambda loc: int(loc["id"]))
    return locs[:limit]


def get_locations() -> list[dict]:
    override = os.getenv("WEATHER_LOCATIONS")
    if override:
        return [
            {"id": str(loc["id"]), "lat": float(loc["lat"]), "lon": float(loc["lon"])}
            for loc in json.loads(override)
        ]
    sizes = {s.strip() for s in os.getenv("WEATHER_HARBOR_SIZES", "Large").split(",") if s.strip()}
    limit = int(os.getenv("WEATHER_MAX_LOCATIONS", "100"))
    locs = select_locations(common.read_latest_payloads("ports_wpi"), sizes, limit)
    if not locs:
        raise SystemExit("no locations: load ports first (ports.py wpi) or set WEATHER_LOCATIONS")
    return locs


def chunks(items: list, size: int) -> Iterator[list]:
    for i in range(0, len(items), size):
        yield items[i : i + size]


def pair_responses(locs: list[dict], body: dict | list) -> list[tuple[str, dict]]:
    """Open-Meteo returns an object for one coordinate and an array for several."""
    results = body if isinstance(body, list) else [body]
    if len(results) != len(locs):
        raise RuntimeError(f"asked for {len(locs)} locations, got {len(results)} back")
    return [
        (
            loc["id"],
            {"location_id": loc["id"], "requested": {"latitude": loc["lat"], "longitude": loc["lon"]}, "response": res},
        )
        for loc, res in zip(locs, results)
    ]


def fetch_marine(client: httpx.Client, locs: list[dict]) -> list[tuple[str, dict]]:
    url = os.getenv("OPEN_METEO_MARINE_URL", DEFAULT_URL)
    days = int(os.getenv("WEATHER_FORECAST_DAYS", "7"))
    batch = int(os.getenv("WEATHER_BATCH_SIZE", "50"))
    out: list[tuple[str, dict]] = []
    for group in chunks(locs, batch):
        body = common.get(
            client,
            url,
            {
                "latitude": ",".join(str(loc["lat"]) for loc in group),
                "longitude": ",".join(str(loc["lon"]) for loc in group),
                "hourly": ",".join(HOURLY),
                "forecast_days": days,
                "timezone": "UTC",
            },
        ).json()
        if isinstance(body, dict) and body.get("error"):
            raise RuntimeError(f"Open-Meteo error: {body.get('reason')}")
        out.extend(pair_responses(group, body))
        log.info("fetched forecasts for %d/%d locations", len(out), len(locs))
        time.sleep(0.5)  # stay well under the free-tier per-minute limit
    return out


def main() -> None:
    common.setup()
    locs = get_locations()
    fetched_at = datetime.now(UTC)
    with common.new_client() as client:
        items = fetch_marine(client, locs)
    common.write_bronze("weather_marine", common.build_rows("open-meteo-marine", items, fetched_at))


if __name__ == "__main__":
    main()
