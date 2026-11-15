select
    port_id,
    valid_time,
    forecast_issued_at,
    lead_hours,
    wave_height_m,
    wave_direction_deg,
    wave_period_s,
    swell_height_m,
    swell_direction_deg,
    swell_period_s,
    wind_wave_height_m,
    current_speed_kmh,
    current_direction_deg,
    sea_surface_temp_c
from {{ source('silver', 'weather_marine_hourly') }}
