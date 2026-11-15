select
    kafka_topic || ':' || kafka_partition || ':' || kafka_offset as position_key,
    mmsi,
    message_type,
    event_ts,
    event_date,
    lat,
    lon,
    sog_knots,
    cog_deg,
    heading_deg,
    nav_status,
    rate_of_turn,
    position_accuracy,
    report_second,
    ship_name,
    bronze_ingested_at
from {{ source('silver', 'ais_positions') }}
