-- Run this in the Neon SQL editor. Replaces the two views only; no data is touched.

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
