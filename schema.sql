-- AQI forecast scorecard: Postgres schema (Neon free tier is enough)
-- Run once, e.g. in the Neon SQL editor. Safe to rerun.

-- Cities being scored (filled from the coverage check)
CREATE TABLE IF NOT EXISTS cities (
    city  text PRIMARY KEY,
    lat   double precision NOT NULL,
    lon   double precision NOT NULL
);

-- Ground-truth monitors: one row per OpenAQ PM2.5 sensor used for a city
CREATE TABLE IF NOT EXISTS stations (
    sensor_id      bigint PRIMARY KEY,
    city           text   NOT NULL REFERENCES cities (city),
    location_id    bigint,
    location_name  text,
    lat            double precision,
    lon            double precision
);

-- Every forecast snapshot we fetch. The API does not return the model run time,
-- so `fetched_at` is the issue time and horizon_h is measured from it.
-- Original forecasts cannot be backfilled later, which is why this must run daily.
CREATE TABLE IF NOT EXISTS forecasts (
    city         text        NOT NULL REFERENCES cities (city),
    fetched_at   timestamptz NOT NULL,
    target_time  timestamptz NOT NULL,
    horizon_h    integer     NOT NULL,
    pm2_5        real,
    PRIMARY KEY (city, fetched_at, target_time)
);
CREATE INDEX IF NOT EXISTS forecasts_target_idx ON forecasts (city, target_time);

-- Hourly observations from OpenAQ (one row per sensor per hour)
CREATE TABLE IF NOT EXISTS observations (
    sensor_id     bigint      NOT NULL REFERENCES stations (sensor_id),
    observed_at   timestamptz NOT NULL,      -- start of the hour, UTC
    pm2_5         real,
    coverage_pct  real,                      -- how complete that hour was, as reported
    PRIMARY KEY (sensor_id, observed_at)
);

-- One row per pipeline run, so gaps and failures are measurable (and reportable)
CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_id         bigserial PRIMARY KEY,
    job            text        NOT NULL,      -- 'forecasts' or 'observations'
    started_at     timestamptz NOT NULL DEFAULT now(),
    finished_at    timestamptz,
    status         text,                      -- 'ok' or 'error'
    rows_written   integer,
    error_message  text
);

-- City-level hourly truth: the MEDIAN across that city's sensors for each UTC hour.
-- Median (not mean) so one faulty monitor does not drag the city value.
-- Completeness: hours built from fewer than 75% of their readings are excluded. In the first
-- 3,179 rows about 86% passed. 75% is a convention; test 50% as a sensitivity check.
--
-- Time alignment: OpenAQ hourly averages are labelled with their START time, and for Indian
-- monitors that start is usually at :30 UTC (the hours follow India local time, UTC+5:30), so a
-- row at 06:30 covers 06:30-07:30 UTC. Adding 30 minutes and truncating to the hour puts that row
-- on 07:00, the forecast hour it is centred on. A UTC-aligned row (06:00-07:00) lands on 06:00.
-- Both kinds of sensor therefore fall into the same hourly bucket and can be compared.
DROP VIEW IF EXISTS forecast_vs_actual;
DROP VIEW IF EXISTS city_hourly_obs;

CREATE VIEW city_hourly_obs AS
SELECT
    s.city,
    date_trunc('hour', o.observed_at + interval '30 minutes') AS hour_utc,
    percentile_cont(0.5) WITHIN GROUP (ORDER BY o.pm2_5)       AS pm2_5_actual,
    count(*)                                                   AS n_sensors
FROM observations o
JOIN stations s USING (sensor_id)
WHERE o.pm2_5 IS NOT NULL
  AND o.pm2_5 >= 0
  AND COALESCE(o.coverage_pct, 100) >= 75    -- keep hours with at least 3 of 4 quarter-hour readings
GROUP BY s.city, date_trunc('hour', o.observed_at + interval '30 minutes');

-- The analysis table: each forecast matched to what actually happened
CREATE VIEW forecast_vs_actual AS
SELECT
    f.city,
    f.fetched_at,
    f.target_time,
    f.horizon_h,
    f.pm2_5          AS forecast,
    a.pm2_5_actual   AS actual,
    a.n_sensors,
    f.pm2_5 - a.pm2_5_actual AS error
FROM forecasts f
JOIN city_hourly_obs a
  ON a.city = f.city
 AND a.hour_utc = date_trunc('hour', f.target_time)
WHERE f.pm2_5 IS NOT NULL;
