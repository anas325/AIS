-- A port call cannot depart before it arrives, and every call has at least one position.
select port_call_id
from {{ ref('fct_port_calls') }}
where departure_ts < arrival_ts
   or dwell_hours < 0
   or position_count < 1
