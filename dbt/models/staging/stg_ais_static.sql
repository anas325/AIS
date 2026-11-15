select
    kafka_topic || ':' || kafka_partition || ':' || kafka_offset as static_key,
    mmsi,
    message_type,
    static_part,
    event_ts,
    event_date,
    name,
    call_sign,
    imo,
    ship_type,
    length_m,
    beam_m,
    draught_m,
    destination,
    eta,
    bronze_ingested_at
from {{ source('silver', 'ais_static') }}
