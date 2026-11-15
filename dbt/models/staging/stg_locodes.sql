select
    locode,
    country_code,
    location_code,
    name,
    name_ascii,
    subdivision,
    status,
    is_port,
    is_rail,
    is_road,
    is_airport,
    iata,
    lat,
    lon
from {{ source('silver', 'locodes') }}
