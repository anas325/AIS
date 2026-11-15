select mmsi, event_date, count(*) as n
from {{ ref('fct_vessel_daily_activity') }}
group by mmsi, event_date
having count(*) > 1
