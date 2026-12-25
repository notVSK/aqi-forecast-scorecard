AQI Forecast Scorecard (India)

How far ahead can a free air-quality forecast be trusted for Indian cities, and where does it fail?

A logistics or event operator has to decide 24 to 48 hours ahead whether to reschedule outdoor work. This project scores a public PM2.5 forecast against ground-truth monitor readings, by city and forecast horizon, and aims to end in a decision rule (for example, "trust 24h forecasts; add a buffer at 48h in <city> in winter").

Status: data collection in progress (forecast snapshots started on <date>). No results are reported yet; findings will be added once enough forecast-versus-actual pairs have accumulated.

How it works
Piece	What it does
ingest_forecasts.py	Saves the Open-Meteo PM2.5 forecast for every city, 4 times a day (GitHub Actions)
ingest_observations.py	Loads hourly PM2.5 from the OpenAQ monitors, 4 times a day; re-reads the last 3 days and upserts so late data and missed runs heal themselves
schema.sql	Postgres tables and the views that match each forecast to what actually happened
check_coverage.py, make_seed.py	Find which cities have reporting OpenAQ monitors and generate seed.sql
pipeline_runs table	Logs every run, so missed or failed runs are measurable

Forecasts have to be collected live: the forecast API does not keep the forecasts it issued, so they cannot be recovered later. Observations are fetched separately and can be backfilled.

Cities: Delhi, Mumbai, Kolkata, Pune, Ahmedabad, Hyderabad, Bengaluru, Chennai (chosen from measured monitor coverage; up to 10 monitors nearest each city centre).

Run it yourself
Create a Postgres database (Neon's free plan works) and run schema.sql, then seed.sql.
Add GitHub Actions secrets: DATABASE_URL (the connection string) and OPENAQ_API_KEY (a free OpenAQ key).
The workflows in .github/workflows/ (forecasts.yml, observations.yml) then run on a schedule, or by hand from the Actions tab. The observations workflow takes a days input to backfill history.

To rebuild seed.sql: get a free OpenAQ API key, set OPENAQ_API_KEY, run python check_coverage.py, then python make_seed.py.

Method notes and limitations
Issue time is approximate. The forecast API does not return the model run time, so the horizon is measured from the time each snapshot was fetched.
Spatial mismatch. The forecast model grid is coarse (about 45 km) while monitors are point measurements, which creates some error independent of forecast quality.
Ground truth is the median of a city's monitors for each hour, to limit the effect of a faulty monitor. The monitors come from several networks with different instruments.
Completeness filter. Hourly monitor values built from under 75% of their readings are excluded (about 14% of the first rows). 75% is a convention, so results are checked at a looser threshold too.
Observation latency. At the time of the coverage check most Indian monitors on OpenAQ were about a day behind, so scoring lags real time by roughly a day.
Scheduler reliability. GitHub Actions can delay or skip scheduled runs, and disables scheduled workflows in a public repository after 60 days without activity. Missed runs reduce sample size but do not corrupt results.
Data sources and attribution
Forecasts: Open-Meteo Air Quality API (CAMS global atmospheric composition forecasts).
Observations: OpenAQ.

Check each provider's current attribution and terms of use before publishing results.