-- Grain: one row per vessel per day.
-- Distance sums great-circle legs between consecutive positions, skipping legs across long
-- reporting gaps and legs implying an impossible speed (position glitches).
with legs as (
    select
        mmsi,
        event_date,
        event_ts,
        sog_knots,
        lag(event_ts) over w as prev_ts,
        {{ haversine_km('lag(lat) over w', 'lag(lon) over w', 'lat', 'lon') }} / 1.852 as leg_nm
    from {{ ref('stg_ais_positions') }}
    window w as (partition by mmsi order by event_ts)
),

scored as (
    select
        *,
        date_diff('second', prev_ts, event_ts) as gap_s
    from legs
),

visits as (
    select mmsi, cast(arrival_ts as date) as event_date, count(*) as port_arrivals
    from {{ ref('int_port_visits') }}
    group by mmsi, cast(arrival_ts as date)
)

select
    s.mmsi,
    s.event_date,
    count(*) as position_count,
    min(s.event_ts) as first_position_at,
    max(s.event_ts) as last_position_at,
    avg(s.sog_knots) as avg_sog_knots,
    max(s.sog_knots) as max_sog_knots,
    avg(case when s.sog_knots < 0.5 then 1.0 else 0.0 end) as stationary_share,
    coalesce(sum(case
        when s.gap_s > 0
            and s.gap_s <= {{ var('max_track_gap_minutes') }} * 60
            and s.leg_nm / (s.gap_s / 3600.0) <= {{ var('max_plausible_speed_knots') }}
        then s.leg_nm
    end), 0) as distance_nm,
    coalesce(max(v.port_arrivals), 0) as port_arrivals
from scored as s
left join visits as v using (mmsi, event_date)
group by s.mmsi, s.event_date
