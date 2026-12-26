-- Dashboard-ready fact table: one row per city per day.
select
    city,
    reading_date,
    round(avg(us_aqi)::numeric, 1) as avg_aqi,
    max(us_aqi) as max_aqi,
    round(avg(pm2_5)::numeric, 1) as avg_pm2_5,
    round(avg(pm10)::numeric, 1) as avg_pm10,
    round(avg(temperature_c)::numeric, 1) as avg_temperature_c,
    round(avg(humidity_pct)::numeric, 1) as avg_humidity_pct,
    round(avg(wind_speed_kmh)::numeric, 1) as avg_wind_speed_kmh,
    count(*) filter (where us_aqi > 150) as unhealthy_hours,
    count(*) as hours_reported
from {{ ref('stg_air_quality') }}
group by city, reading_date
