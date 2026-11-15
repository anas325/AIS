-- int_weather_latest_forecast must have exactly one row per port and valid hour.
select port_id, valid_time, count(*) as n
from {{ ref('int_weather_latest_forecast') }}
group by port_id, valid_time
having count(*) > 1
