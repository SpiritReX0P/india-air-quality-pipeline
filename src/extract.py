"""Extract hourly weather + air-quality data for Indian cities from Open-Meteo.

Free APIs, no API key required:
  Weather:     https://api.open-meteo.com/v1/forecast
  Air quality: https://air-quality-api.open-meteo.com/v1/air-quality

Usage:
  python src/extract.py                 # writes data/raw/air_quality_<date>.csv
  python src/extract.py --days 7        # backfill last 7 days (past_days)
"""
import argparse
import csv
import json
import urllib.parse
import urllib.request
from datetime import date
from pathlib import Path

CITIES = [
    ("Delhi", 28.6139, 77.2090),
    ("Mumbai", 19.0760, 72.8777),
    ("Bengaluru", 12.9716, 77.5946),
    ("Chennai", 13.0827, 80.2707),
    ("Kolkata", 22.5726, 88.3639),
    ("Hyderabad", 17.3850, 78.4867),
    ("Pune", 18.5204, 73.8567),
    ("Ahmedabad", 23.0225, 72.5714),
]

FIELDS = [
    "city", "latitude", "longitude", "timestamp",
    "temperature_c", "humidity_pct", "wind_speed_kmh",
    "pm2_5", "pm10", "carbon_monoxide", "nitrogen_dioxide",
    "ozone", "us_aqi",
]


def fetch_json(base_url: str, params: dict, retries: int = 3) -> dict:
    """Fetch JSON with backoff. Open-Meteo rate-limits (HTTP 429) shared IPs,
    so a real pipeline must retry politely instead of crashing the DAG."""
    import time
    import urllib.error

    url = f"{base_url}?{urllib.parse.urlencode(params)}"
    request = urllib.request.Request(
        url, headers={"User-Agent": "air-quality-pipeline/1.0 (portfolio project)"}
    )
    for attempt in range(retries):
        try:
            with urllib.request.urlopen(request, timeout=30) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            if exc.code != 429 or attempt == retries - 1:
                raise
            wait = int(exc.headers.get("Retry-After", 2 ** attempt * 5))
            print(f"Rate-limited (429), waiting {wait}s before retry...")
            time.sleep(wait)
    raise RuntimeError("unreachable")


def extract_city(city: str, lat: float, lon: float, past_days: int) -> list[dict]:
    weather = fetch_json(
        "https://api.open-meteo.com/v1/forecast",
        {
            "latitude": lat, "longitude": lon,
            "hourly": "temperature_2m,relative_humidity_2m,wind_speed_10m",
            "past_days": past_days, "forecast_days": 1,
            "timezone": "Asia/Kolkata",
        },
    )["hourly"]

    air = fetch_json(
        "https://air-quality-api.open-meteo.com/v1/air-quality",
        {
            "latitude": lat, "longitude": lon,
            "hourly": "pm2_5,pm10,carbon_monoxide,nitrogen_dioxide,ozone,us_aqi",
            "past_days": past_days, "forecast_days": 1,
            "timezone": "Asia/Kolkata",
        },
    )["hourly"]

    # Index air-quality rows by timestamp so the two APIs join cleanly.
    air_by_time = {t: i for i, t in enumerate(air["time"])}
    rows = []
    for i, ts in enumerate(weather["time"]):
        j = air_by_time.get(ts)
        if j is None:
            continue
        rows.append({
            "city": city, "latitude": lat, "longitude": lon, "timestamp": ts,
            "temperature_c": weather["temperature_2m"][i],
            "humidity_pct": weather["relative_humidity_2m"][i],
            "wind_speed_kmh": weather["wind_speed_10m"][i],
            "pm2_5": air["pm2_5"][j],
            "pm10": air["pm10"][j],
            "carbon_monoxide": air["carbon_monoxide"][j],
            "nitrogen_dioxide": air["nitrogen_dioxide"][j],
            "ozone": air["ozone"][j],
            "us_aqi": air["us_aqi"][j],
        })
    return rows


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--days", type=int, default=1,
                        help="past_days to fetch (1 = yesterday + today)")
    parser.add_argument("--out", default=None, help="output CSV path")
    args = parser.parse_args()

    all_rows: list[dict] = []
    for city, lat, lon in CITIES:
        rows = extract_city(city, lat, lon, args.days)
        print(f"{city}: {len(rows)} hourly rows")
        all_rows.extend(rows)

    out = Path(args.out or f"data/raw/air_quality_{date.today().isoformat()}.csv")
    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=FIELDS)
        writer.writeheader()
        writer.writerows(all_rows)
    print(f"Wrote {len(all_rows)} rows -> {out}")


if __name__ == "__main__":
    main()
