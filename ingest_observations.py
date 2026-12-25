"""
Load recent hourly PM2.5 readings from OpenAQ for every monitor in the `stations` table.

Environment:
    DATABASE_URL     Postgres connection string (Neon)
    OPENAQ_API_KEY   free OpenAQ key (sent as the X-API-Key header)

Usage:
    python ingest_observations.py            # last 3 days (the normal scheduled run)
    python ingest_observations.py --days 14  # backfill: OpenAQ keeps history, so gaps can be filled

Design notes
  * Every run re-reads a trailing window and UPSERTS. Indian monitors on OpenAQ arrive about
    a day late, and a skipped run would otherwise leave a permanent gap; with the overlap,
    late data is picked up and missed runs heal themselves.
  * Uses the precomputed hourly endpoint: /v3/sensors/{id}/hours.
  * observed_at is the START of the averaging hour (period.datetimeFrom, UTC). Rows whose period
    is not one hour long are skipped and counted, so a change in API behaviour is visible.
  * Free-tier limits are 60 requests/minute and 2,000/hour, so requests are paced ~1.1 s apart.
  * A sensor that returns 404 is skipped with a warning (retired monitor). Any other failure is
    recorded and makes the run exit 1, so GitHub shows it as failed.
"""
import argparse
import os
import sys
import time
from datetime import datetime, timedelta, timezone

import psycopg
import requests

API = "https://api.openaq.org/v3"
PM25_PARAMETER_ID = 2
PAGE_LIMIT = 1000
PACE_SECONDS = 1.1
RETRIES = 4


def parse_utc(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


class Skip(Exception):
    """A sensor that should be skipped without failing the run (e.g. HTTP 404)."""


def get_page(session, sensor_id, start, end, page, limit):
    params = {
        "datetime_from": start.isoformat(),
        "datetime_to": end.isoformat(),
        "limit": limit,
        "page": page,
    }
    last_error = None
    for attempt in range(RETRIES):
        time.sleep(PACE_SECONDS)
        try:
            r = session.get(f"{API}/sensors/{sensor_id}/hours", params=params, timeout=30)
        except requests.RequestException as exc:
            last_error = exc
            time.sleep(5 * 2 ** attempt)
            continue
        if r.status_code == 404:
            raise Skip(f"sensor {sensor_id} not found")
        if r.status_code == 429 or r.status_code >= 500:
            last_error = requests.HTTPError(f"HTTP {r.status_code}")
            time.sleep(15 * (attempt + 1))
            continue
        r.raise_for_status()
        return r.json()
    raise RuntimeError(f"gave up after {RETRIES} attempts: {last_error}")


def rows_from_results(sensor_id, results):
    """Return (rows, skipped_count). Row = (sensor_id, observed_at, pm2_5, coverage_pct)."""
    rows, skipped = [], 0
    for item in results:
        param = item.get("parameter") or {}
        period = item.get("period") or {}
        start = (period.get("datetimeFrom") or {}).get("utc")
        end = (period.get("datetimeTo") or {}).get("utc")
        if param.get("id") != PM25_PARAMETER_ID or not start or not end:
            skipped += 1
            continue
        start_dt, end_dt = parse_utc(start), parse_utc(end)
        if end_dt - start_dt != timedelta(hours=1):       # not an hourly average
            skipped += 1
            continue
        coverage = (item.get("coverage") or {}).get("percentComplete")
        rows.append((sensor_id, start_dt, item.get("value"), coverage))
    return rows, skipped


def fetch_sensor(session, sensor_id, start, end):
    """All hourly rows for one sensor in the window, following pages."""
    limit = PAGE_LIMIT
    all_rows, skipped, page = [], 0, 1
    while True:
        try:
            payload = get_page(session, sensor_id, start, end, page, limit)
        except requests.HTTPError as exc:
            if exc.response is not None and exc.response.status_code == 422 and limit > 100:
                limit = 100                                   # server rejected the page size: retry smaller
                page = 1
                all_rows, skipped = [], 0
                continue
            raise
        results = payload.get("results", [])
        rows, sk = rows_from_results(sensor_id, results)
        all_rows.extend(rows)
        skipped += sk
        if len(results) < limit:
            return all_rows, skipped
        page += 1


UPSERT = (
    "INSERT INTO observations (sensor_id, observed_at, pm2_5, coverage_pct) "
    "VALUES (%s, %s, %s, %s) "
    "ON CONFLICT (sensor_id, observed_at) DO UPDATE "
    "SET pm2_5 = EXCLUDED.pm2_5, coverage_pct = EXCLUDED.coverage_pct"
)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--days", type=int, default=3, help="trailing window to (re)load")
    args = parser.parse_args()

    url = os.environ.get("DATABASE_URL")
    key = os.environ.get("OPENAQ_API_KEY")
    if not url:
        sys.exit("DATABASE_URL is not set")
    if not key:
        sys.exit("OPENAQ_API_KEY is not set")

    end = datetime.now(timezone.utc).replace(microsecond=0)
    start = end - timedelta(days=args.days)
    failures, total_rows, total_skipped, not_found = [], 0, 0, 0

    with psycopg.connect(url, connect_timeout=30) as conn, conn.cursor() as cur:
        cur.execute("INSERT INTO pipeline_runs (job, started_at) VALUES ('observations', %s) RETURNING run_id", (end,))
        run_id = cur.fetchone()[0]
        conn.commit()

        cur.execute("SELECT sensor_id, city FROM stations ORDER BY city, sensor_id")
        sensors = cur.fetchall()

        with requests.Session() as session:
            session.headers.update({"X-API-Key": key})
            for sensor_id, city in sensors:
                try:
                    rows, skipped = fetch_sensor(session, sensor_id, start, end)
                    cur.executemany(UPSERT, rows)
                    conn.commit()
                    total_rows += len(rows)
                    total_skipped += skipped
                except Skip as exc:
                    conn.rollback()
                    not_found += 1
                    print(f"{city:10s} sensor {sensor_id}: skipped ({exc})", file=sys.stderr)
                except Exception as exc:
                    conn.rollback()
                    failures.append(f"{city}/{sensor_id}: {exc}")
                    print(f"{city:10s} sensor {sensor_id}: FAILED: {exc}", file=sys.stderr)

        status = "ok" if not failures else ("error" if len(failures) == len(sensors) else "partial")
        note = "; ".join(failures)[:1000] or None
        cur.execute("UPDATE pipeline_runs SET finished_at = now(), status = %s, rows_written = %s, "
                    "error_message = %s WHERE run_id = %s", (status, total_rows, note, run_id))
        conn.commit()

    print(f"run {run_id}: {status}; {len(sensors)} sensors, {total_rows} hourly rows upserted, "
          f"{total_skipped} non-hourly/non-PM2.5 rows skipped, {not_found} sensors not found")
    if failures:
        sys.exit(1)


if __name__ == "__main__":
    main()
