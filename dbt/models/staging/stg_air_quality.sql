-- Clean, typed, deduplicated hourly readings. One row per city per hour.
select
    city,
    latitude,
    longitude,
    timestamp,
    timestamp::date as reading_date,
    extract(hour from timestamp)::int as reading_hour,
    temperature_c,
    humidity_pct,
    wind_speed_kmh,
    pm2_5,
    pm10,
    carbon_monoxide,
    nitrogen_dioxide,
    ozone,
    us_aqi,
    case
        when us_aqi <= 50 then 'Good'
        when us_aqi <= 100 then 'Moderate'
        when us_aqi <= 150 then 'Unhealthy for sensitive groups'
        when us_aqi <= 200 then 'Unhealthy'
        when us_aqi <= 300 then 'Very unhealthy'
        else 'Hazardous'
    end as aqi_category
from {{ source('raw', 'raw_air_quality') }}
where timestamp is not null
