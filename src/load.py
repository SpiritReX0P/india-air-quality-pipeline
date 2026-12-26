"""Load the raw CSV into Postgres (raw_air_quality), idempotently.

Re-running for the same city+timestamp updates the row instead of duplicating
it -- this is the single most important habit in data engineering.

Env: DATABASE_URL, e.g. postgresql://airflow:airflow@localhost:5433/air_quality
Usage: python src/load.py data/raw/air_quality_2026-12-26.csv
"""
import csv
import os
import sys

import psycopg2
from psycopg2.extras import execute_values

DDL = """
CREATE TABLE IF NOT EXISTS raw_air_quality (
    city              TEXT NOT NULL,
    latitude          DOUBLE PRECISION,
    longitude         DOUBLE PRECISION,
    timestamp         TIMESTAMP NOT NULL,
    temperature_c     DOUBLE PRECISION,
    humidity_pct      DOUBLE PRECISION,
    wind_speed_kmh    DOUBLE PRECISION,
    pm2_5             DOUBLE PRECISION,
    pm10              DOUBLE PRECISION,
    carbon_monoxide   DOUBLE PRECISION,
    nitrogen_dioxide  DOUBLE PRECISION,
    ozone             DOUBLE PRECISION,
    us_aqi            DOUBLE PRECISION,
    loaded_at         TIMESTAMP DEFAULT NOW(),
    PRIMARY KEY (city, timestamp)
);
"""

UPSERT = """
INSERT INTO raw_air_quality (
    city, latitude, longitude, timestamp, temperature_c, humidity_pct,
    wind_speed_kmh, pm2_5, pm10, carbon_monoxide, nitrogen_dioxide, ozone, us_aqi
) VALUES %s
ON CONFLICT (city, timestamp) DO UPDATE SET
    temperature_c = EXCLUDED.temperature_c,
    humidity_pct = EXCLUDED.humidity_pct,
    wind_speed_kmh = EXCLUDED.wind_speed_kmh,
    pm2_5 = EXCLUDED.pm2_5, pm10 = EXCLUDED.pm10,
    carbon_monoxide = EXCLUDED.carbon_monoxide,
    nitrogen_dioxide = EXCLUDED.nitrogen_dioxide,
    ozone = EXCLUDED.ozone, us_aqi = EXCLUDED.us_aqi,
    loaded_at = NOW();
"""

COLS = [
    "city", "latitude", "longitude", "timestamp", "temperature_c",
    "humidity_pct", "wind_speed_kmh", "pm2_5", "pm10", "carbon_monoxide",
    "nitrogen_dioxide", "ozone", "us_aqi",
]


def num(value: str):
    return float(value) if value not in ("", None) else None


def main() -> None:
    if len(sys.argv) != 2:
        raise SystemExit("Usage: python src/load.py <csv_path>")
    dsn = os.environ.get(
        "DATABASE_URL", "postgresql://airflow:airflow@localhost:5433/air_quality"
    )
    with open(sys.argv[1], newline="") as f:
        rows = [
            tuple(r[c] if c in ("city", "timestamp") else num(r[c]) for c in COLS)
            for r in csv.DictReader(f)
        ]
    with psycopg2.connect(dsn) as conn, conn.cursor() as cur:
        cur.execute(DDL)
        execute_values(cur, UPSERT, rows, page_size=1000)
    print(f"Upserted {len(rows)} rows into raw_air_quality")


if __name__ == "__main__":
    main()
