select port_id, traffic_date, count(*) as n
from {{ ref('fct_port_daily_traffic') }}
group by port_id, traffic_date
having count(*) > 1
