-- Grain: one row per port per day on which at least one vessel was inside its geofence.
-- Weather is the daily summary of the latest forecast for that port.
with presence as (
    select
        port_id,
        event_date as traffic_date,
        count(distinct mmsi) as vessels_present,
        count(*) as position_count
    from {{ ref('int_position_port_matches') }}
    group by port_id, event_date
),

arrivals as (
    select port_id, cast(arrival_ts as date) as traffic_date, count(*) as arrivals
    from {{ ref('int_port_visits') }}
    group by port_id, cast(arrival_ts as date)
),

departures as (
    select
        port_id,
        cast(departure_ts as date) as traffic_date,
        count(*) as departures,
        avg(date_diff('second', arrival_ts, departure_ts) / 3600.0) as avg_dwell_hours
    from {{ ref('int_port_visits') }}
    where not is_open
    group by port_id, cast(departure_ts as date)
),

weather as (
    select
        port_id,
        valid_date as traffic_date,
        avg(wave_height_m) as avg_wave_height_m,
        max(wave_height_m) as max_wave_height_m,
        avg(current_speed_kmh) as avg_current_speed_kmh,
        avg(sea_surface_temp_c) as avg_sea_surface_temp_c
    from {{ ref('int_weather_latest_forecast') }}
    group by port_id, valid_date
)

select
    p.port_id,
    p.traffic_date,
    p.vessels_present,
    p.position_count,
    coalesce(a.arrivals, 0) as arrivals,
    coalesce(d.departures, 0) as departures,
    d.avg_dwell_hours,
    w.avg_wave_height_m,
    w.max_wave_height_m,
    w.avg_current_speed_kmh,
    w.avg_sea_surface_temp_c
from presence as p
left join arrivals as a using (port_id, traffic_date)
left join departures as d using (port_id, traffic_date)
left join weather as w using (port_id, traffic_date)
