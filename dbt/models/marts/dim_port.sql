-- One row per World Port Index port, enriched from UN/LOCODE where the codes match.
select
    p.port_id,
    p.name as port_name,
    p.alt_name,
    p.unlocode,
    p.country_name,
    p.region_name,
    p.water_body,
    p.harbor_size,
    p.harbor_type,
    p.harbor_use,
    p.channel_depth_m,
    p.anchorage_depth_m,
    p.cargo_pier_depth_m,
    p.max_vessel_length_m,
    p.max_vessel_beam_m,
    p.max_vessel_draft_m,
    p.tidal_range_m,
    p.pilotage_compulsory,
    p.has_vts,
    p.has_container_facility,
    p.has_oil_terminal,
    p.has_lng_terminal,
    p.lat,
    p.lon,
    coalesce(g.radius_km, {{ var('default_geofence_radius_km') }}) as geofence_radius_km,
    l.subdivision,
    l.iata
from {{ ref('stg_ports') }} as p
left join {{ ref('port_geofence_radius') }} as g
    on lower(p.harbor_size) = lower(g.harbor_size)
left join {{ ref('stg_locodes') }} as l
    on p.unlocode = l.locode
