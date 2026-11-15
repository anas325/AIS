-- Grain: one row per vessel visit to a port geofence.
-- Open calls (vessel still in the geofence as of the latest data) have a provisional dwell time.
select
    port_call_id,
    mmsi,
    port_id,
    arrival_ts,
    departure_ts,
    cast(arrival_ts as date) as arrival_date,
    date_diff('second', arrival_ts, departure_ts) / 3600.0 as dwell_hours,
    position_count,
    min_distance_km,
    avg_sog_knots,
    stationary_share,
    is_open
from {{ ref('int_port_visits') }}
