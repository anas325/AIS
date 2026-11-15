-- Grain: one row per cleaned position report. port_id is the geofence the position falls in
-- (null at open sea).
select
    p.position_key,
    p.mmsi,
    p.event_ts,
    p.event_date,
    p.lat,
    p.lon,
    p.sog_knots,
    p.cog_deg,
    p.heading_deg,
    p.nav_status,
    {{ nav_status_desc('p.nav_status') }} as nav_status_desc,
    m.port_id,
    m.distance_km as distance_to_port_km
from {{ ref('stg_ais_positions') }} as p
left join {{ ref('int_position_port_matches') }} as m using (position_key)
