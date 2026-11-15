-- Silver should already guarantee these; gold re-checks them as a regression guard.
select position_key
from {{ ref('fct_vessel_positions') }}
where lat not between -90 and 90
   or lon not between -180 and 180
   or sog_knots < 0 or sog_knots >= 102.3
   or cog_deg < 0 or cog_deg >= 360
