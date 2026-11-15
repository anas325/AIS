-- Assigns each position to the nearest port whose geofence (radius around the port point)
-- contains it. Positions outside every geofence do not appear here.
-- A lat/lon bounding box prefilters the join so haversine only runs on close candidates.
with ports as (
    select
        p.port_id,
        p.lat,
        p.lon,
        coalesce(g.radius_km, {{ var('default_geofence_radius_km') }}) as radius_km
    from {{ ref('stg_ports') }} as p
    left join {{ ref('port_geofence_radius') }} as g
        on lower(p.harbor_size) = lower(g.harbor_size)
    where p.lat is not null and p.lon is not null
),

candidates as (
    select
        pos.position_key,
        pos.mmsi,
        pos.event_ts,
        pos.event_date,
        pos.sog_knots,
        ports.port_id,
        ports.radius_km,
        {{ haversine_km('pos.lat', 'pos.lon', 'ports.lat', 'ports.lon') }} as distance_km
    from {{ ref('stg_ais_positions') }} as pos
    inner join ports
        on pos.lat between ports.lat - ports.radius_km / 111.0 and ports.lat + ports.radius_km / 111.0
        -- a degree of longitude shrinks with latitude; floor the cosine to stay finite near the poles
        and pos.lon between ports.lon - ports.radius_km / (111.0 * greatest(cos(radians(ports.lat)), 0.01))
                        and ports.lon + ports.radius_km / (111.0 * greatest(cos(radians(ports.lat)), 0.01))
)

select
    position_key,
    mmsi,
    event_ts,
    event_date,
    sog_knots,
    port_id,
    distance_km
from candidates
where distance_km <= radius_km
qualify row_number() over (partition by position_key order by distance_km, port_id) = 1
