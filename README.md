# India Air Quality Data Pipeline

An end-to-end data engineering pipeline that ingests hourly weather and
air-quality data for **8 Indian cities**, transforms it with dbt, tests it for
data quality, orchestrates it daily with Airflow, and serves it in a Metabase
dashboard.

![Metabase dashboard](screenshots/dashboard.png)

## Key findings (first run: 19–26 Dec 2026)

From the first 1,536 hourly readings loaded by the pipeline:

- **Delhi's air was hazardous.** On 23 Dec, Delhi averaged **425.5 US AQI**
  over the day, peaking at **486** — deep in the "hazardous" band.
- **Delhi and Kolkata dominated the worst days.** Every one of the 10 worst
  city-days in the dataset belonged to Delhi or Kolkata, and on each of those
  days, **all 24 hours** were in the unhealthy range (AQI > 150) — there was
  no clean-air window at any hour.
- **The dashboard tracks exposure, not just averages.** Alongside daily mean
  and peak AQI, the fact table counts *unhealthy hours* per city per day, and a
  scatter chart explores how wind speed relates to PM2.5 concentration.

> Snapshot note: figures above are from the initial 8-day backfill. The
> pipeline refreshes daily, so current values will differ.

## Architecture

```
Open-Meteo APIs (free, no API key)
  weather + air quality, hourly, 8 cities
        |
        v
  src/extract.py     Python · retries with exponential backoff on HTTP 429
        |  data/raw/*.csv
        v
  src/load.py        Idempotent UPSERT -> PostgreSQL `raw_air_quality`
        |
        v
  dbt                stg_air_quality (view, AQI categories)
        |            -> fct_daily_air_quality (table, daily aggregates)
        |            + 7 data-quality tests (not-null, AQI range)
        v
  Metabase           AQI trend · city ranking · wind vs PM2.5

Orchestration: Apache Airflow DAG `air_quality_pipeline`, daily 01:00 IST
               extract >> load >> dbt run >> dbt test
CI:            GitHub Actions smoke-tests extraction + `dbt parse` on every push
```

![Airflow DAG run](screenshots/airflow-dag.png)

## Tech stack

| Layer | Tools |
|---|---|
| Ingestion | Python (stdlib `urllib`, no API key needed) |
| Warehouse | PostgreSQL 16 |
| Transformation | dbt (staging view + daily fact table, tested) |
| Orchestration | Apache Airflow 2.9 |
| Dashboard | Metabase |
| Infrastructure | Docker Compose (Postgres + Airflow + Metabase) |
| CI | GitHub Actions |

Cities covered: Delhi, Mumbai, Bengaluru, Chennai, Kolkata, Hyderabad, Pune,
Ahmedabad. Metrics per hour: temperature, humidity, wind speed, PM2.5, PM10,
carbon monoxide, nitrogen dioxide, ozone, and US AQI.

## Engineering decisions

- **Idempotent loads** — the loader UPSERTs on `(city, timestamp)`, so
  re-running any day updates rows instead of duplicating them. Safe retries
  and backfills (`extract.py --days 30`) come free.
- **Data tests gate the dashboard** — `dbt test` is the last DAG task; if
  quality checks fail, the run fails loudly instead of publishing bad data.
- **Rate-limit handling** — the extractor retries HTTP 429 responses with
  exponential backoff and respects `Retry-After`.
- **Raw → staging → mart layering** — raw API data lands untouched, dbt
  staging cleans and categorizes it, and the daily fact table is what BI reads.
- **Live data, not a static CSV** — the dashboard changes every day as the
  scheduled DAG ingests new readings.

## Run it locally

Prerequisites: Docker Desktop and Python 3.10+.

```bash
# 1. Start PostgreSQL + Airflow + Metabase
docker compose up -d

# 2. Backfill a week of data and load it
pip install -r requirements.txt
python src/extract.py --days 7
python src/load.py data/raw/air_quality_<today>.csv

# 3. Build and test the dbt models
cp dbt/profiles.yml.example dbt/profiles.yml
cd dbt && dbt deps --profiles-dir . && dbt run --profiles-dir . && dbt test --profiles-dir .
```

Then open:

- **Airflow** — http://localhost:8080 (user `admin`; password in
  `/opt/airflow/standalone_admin_password.txt` inside the container).
  Unpause `air_quality_pipeline` and trigger a run to see the full chain.
- **Metabase** — http://localhost:3000. Connect PostgreSQL with host
  `postgres`, port `5432`, database `air_quality`, user/password
  `airflow` / `airflow`, then chart `analytics.fct_daily_air_quality`.

> Windows note: keep the project outside the `Documents` folder (e.g.
> `C:\dev\`). Windows Defender's Controlled Folder Access can block Git from
> writing there.

## Project structure

```
├── airflow/dags/        Airflow DAG definition
├── dbt/
│   ├── models/staging/  stg_air_quality (cleaned hourly view)
│   ├── models/marts/    fct_daily_air_quality (daily fact table)
│   └── models/schema.yml  sources + data-quality tests
├── src/
│   ├── extract.py       Open-Meteo API extraction with retry/backoff
│   └── load.py          Idempotent Postgres loader (UPSERT)
├── sql/                 Database initialization
├── screenshots/         Dashboard and Airflow run screenshots
├── docker-compose.yml   Postgres + Airflow + Metabase stack
└── .github/workflows/   CI: extraction smoke test + dbt parse
```

## Roadmap

- [ ] Cloud deployment: BigQuery warehouse + Looker Studio dashboard with a
      shareable public link
- [ ] Scheduled cloud execution (Cloud Run job / managed Airflow) so the
      pipeline runs without a local machine
- [ ] AQI threshold alerting (Slack/email when a city crosses AQI 200)
- [ ] More cities and CPCB station data; `dim_city` dimension table
- [ ] dbt source freshness checks and Great Expectations validations

## Data source

[Open-Meteo](https://open-meteo.com/) weather and air-quality APIs — free,
no API key required. AQI values are US AQI.
