select stop_id, stop_code, stop_name, lat, lon, zone_id
from {{ ref('stg_stops') }}
