"""
Step 1 of the AQI scorecard: which Indian cities have PM2.5 monitors that are
actually reporting right now on OpenAQ?

Run once, locally:
    pip install requests
    $env:OPENAQ_API_KEY = "your-key"        # PowerShell
    python check_coverage.py

It writes candidate_sensors.csv and prints a per-city summary. Pick 6-8 cities
with at least 3 ACTIVE sensors; those are the cities the pipeline will score.

Needs a free OpenAQ API key (register at https://explore.openaq.org/register).
Free keys allow 60 requests/minute and 2,000/hour; this script uses one request
per city.
"""
import csv
import os
import sys
import time
from datetime import datetime, timedelta, timezone

import requests

API = "https://api.openaq.org/v3"
PM25_PARAMETER_ID = 2          # OpenAQ parameter id for PM2.5
RADIUS_M = 25_000              # search radius around the city centre; lower it if the API rejects it
ACTIVE_WITHIN_H = 48           # a sensor counts as active if it reported in the last 48 h
MIN_ACTIVE_SENSORS = 3         # minimum for a city to be worth scoring

# Edit freely: name -> (lat, lon)
CITIES = {
    "Delhi": (28.6139, 77.2090),
    "Mumbai": (19.0760, 72.8777),
    "Kolkata": (22.5726, 88.3639),
    "Chennai": (13.0827, 80.2707),
    "Bengaluru": (12.9716, 77.5946),
    "Hyderabad": (17.3850, 78.4867),
    "Pune": (18.5204, 73.8567),
    "Ahmedabad": (23.0225, 72.5714),
    "Lucknow": (26.8467, 80.9462),
    "Patna": (25.5941, 85.1376),
    "Jaipur": (26.9124, 75.7873),
    "Chandigarh": (30.7333, 76.7794),
}


def get_json(path, params, headers, retries=4):
    """GET with a simple back-off for rate limiting (HTTP 429)."""
    for attempt in range(retries):
        r = requests.get(f"{API}{path}", headers=headers, params=params, timeout=30)
        if r.status_code == 429:
            wait = 15 * (attempt + 1)
            print(f"   rate limited, waiting {wait}s ...")
            time.sleep(wait)
            continue
        r.raise_for_status()
        return r.json()
    raise RuntimeError("still rate limited after several retries")


def parse_utc(value):
    """OpenAQ timestamps look like '2026-12-24T09:00:00Z'."""
    if not value:
        return None
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def city_rows(city, lat, lon, headers, now):
    data = get_json(
        "/locations",
        {"coordinates": f"{lat},{lon}", "radius": RADIUS_M,
         "parameters_id": PM25_PARAMETER_ID, "limit": 100},
        headers,
    )
    rows = []
    for loc in data.get("results", []):
        last = parse_utc((loc.get("datetimeLast") or {}).get("utc"))
        coords = loc.get("coordinates") or {}
        for sensor in loc.get("sensors", []):
            if (sensor.get("parameter") or {}).get("id") != PM25_PARAMETER_ID:
                continue
            hours_ago = None if last is None else round((now - last).total_seconds() / 3600, 1)
            rows.append({
                "city": city,
                "location_id": loc.get("id"),
                "location_name": loc.get("name"),
                "sensor_id": sensor.get("id"),
                "last_seen_utc": last.isoformat() if last else "",
                "hours_since_last": hours_ago,
                "active": hours_ago is not None and hours_ago <= ACTIVE_WITHIN_H,
                "lat": coords.get("latitude"),
                "lon": coords.get("longitude"),
            })
    return rows


def main():
    key = os.environ.get("OPENAQ_API_KEY")
    if not key:
        sys.exit("Set the OPENAQ_API_KEY environment variable first.")
    headers = {"X-API-Key": key}
    now = datetime.now(timezone.utc)

    all_rows, summary = [], []
    for city, (lat, lon) in CITIES.items():
        rows = city_rows(city, lat, lon, headers, now)
        all_rows.extend(rows)
        active = sum(1 for r in rows if r["active"])
        summary.append((city, len(rows), active))
        print(f"{city:11s} PM2.5 sensors: {len(rows):3d}   active in last {ACTIVE_WITHIN_H}h: {active:3d}")
        time.sleep(1.1)          # stay well inside 60 requests/minute

    with open("candidate_sensors.csv", "w", newline="", encoding="utf-8") as f:
        fields = ["city", "location_id", "location_name", "sensor_id", "last_seen_utc",
                  "hours_since_last", "active", "lat", "lon"]
        writer = csv.DictWriter(f, fieldnames=fields)
        writer.writeheader()
        writer.writerows(all_rows)

    good = [c for c, _, a in summary if a >= MIN_ACTIVE_SENSORS]
    print(f"\nCities with at least {MIN_ACTIVE_SENSORS} active sensors ({len(good)}): {', '.join(good) or 'none'}")
    print("Details written to candidate_sensors.csv")


if __name__ == "__main__":
    main()
