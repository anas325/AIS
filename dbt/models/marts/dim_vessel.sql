-- One row per vessel (MMSI) seen in either positions or static data.
with positions as (
    select
        mmsi,
        min(event_ts) as first_seen_at,
        max(event_ts) as last_seen_at,
        count(*) as position_count,
        arg_max(ship_name, event_ts) filter (where ship_name is not null) as position_ship_name
    from {{ ref('stg_ais_positions') }}
    group by mmsi
),

vessels as (
    select mmsi from positions
    union
    select mmsi from {{ ref('int_vessel_static_latest') }}
)

select
    v.mmsi,
    s.imo,
    coalesce(s.name, p.position_ship_name) as vessel_name,
    s.call_sign,
    s.ship_type,
    {{ ship_type_category('s.ship_type') }} as ship_category,
    s.length_m,
    s.beam_m,
    s.draught_m,
    s.destination as last_destination,
    s.eta as last_eta,
    p.first_seen_at,
    p.last_seen_at,
    coalesce(p.position_count, 0) as position_count,
    coalesce(s.static_message_count, 0) as static_message_count,
    s.last_static_at
from vessels as v
left join positions as p using (mmsi)
left join {{ ref('int_vessel_static_latest') }} as s using (mmsi)
