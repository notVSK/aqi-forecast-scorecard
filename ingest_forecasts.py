"""
Snapshot the Open-Meteo PM2.5 forecast for every city in the `cities` table.

Why this must run on a schedule: Open-Meteo does not keep the forecasts it issued
(its "past days" feature returns later model output, not the original forecast),
so the only way to score forecasts later is to save each one when it is made.

Environment:
    DATABASE_URL   Postgres connection string (Neon)

Design notes
  * fetched_at is the issue time. The API does not return the model run time, so
    horizon_h = hours from fetched_at to the target hour (approximate).
  * Only hours AFTER fetched_at are stored. The response starts at 00:00 today, and
    those earlier hours are not forecasts any more.
  * Every run is logged in pipeline_runs. Rerunning is safe (ON CONFLICT DO NOTHING).
  * Exit code 1 if any city failed, so the GitHub Actions run shows as failed.
"""
import math
import os
import sys
import time
from datetime import datetime, timezone

import psycopg
import requests

API = "https://air-quality-api.open-meteo.com/v1/air-quality"
FORECAST_DAYS = 5
RETRIES = 4


def fetch_city(session, lat, lon):
    """One city's hourly PM2.5 forecast, with retries for rate limits and server errors."""
    params = {
        "latitude": lat,
        "longitude": lon,
        "hourly": "pm2_5",
        "forecast_days": FORECAST_DAYS,
        "timeformat": "unixtime",   # epoch seconds: no timezone parsing needed
        "timezone": "GMT",
    }
    last_error = None
    for attempt in range(RETRIES):
        try:
            r = session.get(API, params=params, timeout=30)
            if r.status_code == 429 or r.status_code >= 500:
                raise requests.HTTPError(f"HTTP {r.status_code}")
            r.raise_for_status()
            return r.json()
        except requests.RequestException as exc:
            last_error = exc
            time.sleep(5 * 2 ** attempt)
    raise RuntimeError(f"gave up after {RETRIES} attempts: {last_error}")


def rows_from_payload(city, payload, fetched_at):
    """Turn the API payload into (city, fetched_at, target_time, horizon_h, pm2_5) rows."""
    times = payload["hourly"]["time"]
    values = payload["hourly"]["pm2_5"]
    rows = []
    for t, v in zip(times, values):
        target = datetime.fromtimestamp(t, tz=timezone.utc)
        horizon = math.ceil((target - fetched_at).total_seconds() / 3600)
        if horizon < 1:             # already in the past when we fetched: not a forecast
            continue
        rows.append((city, fetched_at, target, horizon, v))
    return rows


def main():
    url = os.environ.get("DATABASE_URL")
    if not url:
        sys.exit("DATABASE_URL is not set")

    fetched_at = datetime.now(timezone.utc).replace(microsecond=0)
    failures = []

    with psycopg.connect(url, connect_timeout=30) as conn:
        with conn.cursor() as cur:
            cur.execute("INSERT INTO pipeline_runs (job, started_at) VALUES ('forecasts', %s) RETURNING run_id",
                        (fetched_at,))
            run_id = cur.fetchone()[0]
            conn.commit()

            cur.execute("SELECT city, lat, lon FROM cities ORDER BY city")
            cities = cur.fetchall()

            with requests.Session() as session:
                for city, lat, lon in cities:
                    try:
                        payload = fetch_city(session, lat, lon)
                        rows = rows_from_payload(city, payload, fetched_at)
                        cur.executemany(
                            "INSERT INTO forecasts (city, fetched_at, target_time, horizon_h, pm2_5) "
                            "VALUES (%s, %s, %s, %s, %s) ON CONFLICT DO NOTHING", rows)
                        conn.commit()
                        print(f"{city:10s} {len(rows)} forecast hours stored")
                    except Exception as exc:         # one bad city must not stop the others
                        conn.rollback()
                        failures.append(f"{city}: {exc}")
                        print(f"{city:10s} FAILED: {exc}", file=sys.stderr)

            cur.execute("SELECT count(*) FROM forecasts WHERE fetched_at = %s", (fetched_at,))
            written = cur.fetchone()[0]
            status = "ok" if not failures else ("error" if len(failures) == len(cities) else "partial")
            cur.execute("UPDATE pipeline_runs SET finished_at = now(), status = %s, rows_written = %s, "
                        "error_message = %s WHERE run_id = %s",
                        (status, written, "; ".join(failures) or None, run_id))
            conn.commit()

    print(f"run {run_id}: {status}, {written} rows written")
    if failures:
        sys.exit(1)


if __name__ == "__main__":
    main()
