-- Silver static data is one row per message with nulls for fields a message does not carry
-- (class B part A has only a name). Take the latest NON-NULL value of each attribute per MMSI.
select
    mmsi,
    arg_max(name, event_ts) filter (where name is not null) as name,
    arg_max(call_sign, event_ts) filter (where call_sign is not null) as call_sign,
    arg_max(imo, event_ts) filter (where imo is not null) as imo,
    arg_max(ship_type, event_ts) filter (where ship_type is not null) as ship_type,
    arg_max(length_m, event_ts) filter (where length_m is not null) as length_m,
    arg_max(beam_m, event_ts) filter (where beam_m is not null) as beam_m,
    arg_max(draught_m, event_ts) filter (where draught_m is not null) as draught_m,
    arg_max(destination, event_ts) filter (where destination is not null) as destination,
    arg_max(eta, event_ts) filter (where eta is not null) as eta,
    max(event_ts) as last_static_at,
    count(*) as static_message_count
from {{ ref('stg_ais_static') }}
group by mmsi
