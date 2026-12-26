# India Air Quality Data Pipeline

An end-to-end, deployed data engineering project: hourly weather + air-quality
data for 8 Indian cities, orchestrated daily, transformed with dbt, tested,
and served in a BI dashboard.

**Business questions it answers**
- Which city had the worst air this week, and how many "unhealthy hours" did it have?
- Does wind speed / humidity actually correlate with PM2.5 in Delhi in winter?
- What is the 30-day AQI trend per city, and which city is improving?

## Architecture

```
Open-Meteo APIs (free, no key)
  weather + air quality, hourly, 8 cities
        |
        v
  src/extract.py        Python, retries with backoff on HTTP 429
        |  data/raw/*.csv
        v
  src/load.py           idempotent UPSERT -> Postgres raw_air_quality
        |
        v
  dbt                   stg_air_quality (view) -> fct_daily_air_quality (table)
        |               + not-null / range tests
        v
  Metabase dashboard    AQI trend, city ranking, unhealthy hours, PM2.5 vs wind

Orchestration: Airflow DAG `air_quality_pipeline`, daily 01:00 IST
               extract >> load >> dbt run >> dbt test
CI:            GitHub Actions smoke-tests extraction + `dbt parse` on every push
```

## Stack

Python · PostgreSQL · Apache Airflow · dbt · Docker Compose · Metabase · GitHub Actions
Cloud upgrade path: BigQuery (warehouse) + Cloud Composer/Astronomer (Airflow) + Looker Studio.

## Run it locally (free, ~15 minutes)

```bash
# 1. Start Postgres + Airflow + Metabase
docker compose up -d

# 2. Airflow UI:  http://localhost:8080   (user: admin, password from:
#    docker compose exec airflow cat /opt/airflow/standalone_admin_password.txt)
#    Metabase:    http://localhost:3000   (connect to postgres:5432, db air_quality,
#    user/password: airflow / airflow)

# 3. Or run the pipeline steps manually:
pip install -r requirements.txt
python src/extract.py --days 7        # backfill a week so charts look real
python src/load.py data/raw/air_quality_$(date +%F).csv
cp dbt/profiles.yml.example dbt/profiles.yml
cd dbt && dbt deps --profiles-dir . && dbt run --profiles-dir . && dbt test --profiles-dir .
```

In Airflow, unpause `air_quality_pipeline` and trigger it once manually to
prove the DAG works end to end, then let the daily schedule take over.

## Build plan (10-14 days, 1-2 hrs/day)

| Days | Milestone | Done when |
|---|---|---|
| 1-2 | Extract + load | CSV lands in Postgres; re-running creates no duplicates |
| 3-4 | dbt models + tests | `dbt run` and `dbt test` pass; daily fact table exists |
| 5-6 | Airflow DAG | One manual trigger runs all 4 tasks green |
| 7-8 | Metabase dashboard | 4 charts: AQI trend, city ranking, unhealthy hours, PM2.5 vs wind |
| 9-10 | Deploy | DAG running on a schedule (see below); dashboard link is shareable |
| 11-14 | Polish | README screenshots, architecture diagram, 3 written insights |

## Deployment options (pick one)

1. **Free / portfolio (recommended first):** Run Docker Compose on your laptop
   or a free-tier VM (Oracle Cloud Always Free / GCP e2-micro), expose Metabase
   read-only, screenshot everything for GitHub.
2. **Cloud-native (stronger resume):** Load into **BigQuery** (free tier:
   10 GB storage, 1 TB queries/month), swap `dbt-postgres` for `dbt-bigquery`,
   schedule with **Astronomer** trial or Cloud Scheduler + Cloud Run job,
   dashboard in **Looker Studio** (free, shareable link).
3. **Managed Airflow:** Astronomer / MWAA if you later want production Airflow
   without operating it yourself.

## What makes this project stand out

- **Idempotent loads** — re-running any day is safe (UPSERT on city+timestamp).
- **Data tests gate the dashboard** — `dbt test` failure fails the DAG.
- **Backfill support** — `extract.py --days 30` rebuilds history.
- **Real, live data** — not a static Kaggle CSV; the dashboard changes daily.
- **Rate-limit handling** — exponential backoff on HTTP 429.

## Resume bullet (copy/adapt)

> Built and deployed an end-to-end data pipeline (Python, Airflow, dbt,
> PostgreSQL, Docker) ingesting hourly air-quality/weather data for 8 Indian
> cities from Open-Meteo APIs, with idempotent loads, dbt data-quality tests,
> GitHub Actions CI, and a Metabase dashboard tracking AQI trends and
> unhealthy-hour exposure.

## Next upgrades

- Add CPCB station data or more cities; add a `dim_city` dimension table.
- Alerting: Slack/email when a city's AQI crosses 200 (Airflow callback).
- Data quality: Great Expectations checks + freshness SLA in dbt sources.
- Partition/cluster the warehouse table by date and city (BigQuery version).
