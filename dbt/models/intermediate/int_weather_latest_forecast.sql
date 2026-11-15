-- Weather is stored per forecast issue time. For each port and valid hour keep the most
-- recently issued forecast, i.e. the best available estimate.
select
    port_id,
    valid_time,
    cast(valid_time as date) as valid_date,
    forecast_issued_at,
    wave_height_m,
    wave_period_s,
    swell_height_m,
    wind_wave_height_m,
    current_speed_kmh,
    sea_surface_temp_c
from {{ ref('stg_weather_marine_hourly') }}
qualify row_number() over (
    partition by port_id, valid_time
    order by forecast_issued_at desc
) = 1
