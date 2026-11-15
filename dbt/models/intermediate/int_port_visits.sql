-- Gaps-and-islands over geofence matches: for each vessel and port, consecutive positions
-- belong to one visit until the vessel is unseen in the geofence for visit_gap_hours.
with ordered as (
    select
        *,
        lag(event_ts) over (partition by mmsi, port_id order by event_ts) as prev_ts
    from {{ ref('int_position_port_matches') }}
),

flagged as (
    select
        *,
        case
            when prev_ts is null
                or event_ts - prev_ts > interval '{{ var("visit_gap_hours") }} hours'
            then 1 else 0
        end as is_new_visit
    from ordered
),

numbered as (
    select
        *,
        sum(is_new_visit) over (
            partition by mmsi, port_id order by event_ts
            rows between unbounded preceding and current row
        ) as visit_seq
    from flagged
),

visits as (
    select
        mmsi,
        port_id,
        visit_seq,
        min(event_ts) as arrival_ts,
        max(event_ts) as departure_ts,
        count(*) as position_count,
        min(distance_km) as min_distance_km,
        avg(sog_knots) as avg_sog_knots,
        avg(case when sog_knots < 0.5 then 1.0 else 0.0 end) as stationary_share
    from numbered
    group by mmsi, port_id, visit_seq
),

latest as (
    select max(event_ts) as latest_event_ts from {{ ref('stg_ais_positions') }}
)

select
    md5(cast(v.mmsi as varchar) || '|' || cast(v.port_id as varchar) || '|' || cast(v.arrival_ts as varchar)) as port_call_id,
    v.mmsi,
    v.port_id,
    v.arrival_ts,
    v.departure_ts,
    v.position_count,
    v.min_distance_km,
    v.avg_sog_knots,
    v.stationary_share,
    -- Still inside the geofence as far as the data shows: last seen within the gap window.
    (v.departure_ts > l.latest_event_ts - interval '{{ var("visit_gap_hours") }} hours') as is_open
from visits as v
cross join latest as l
