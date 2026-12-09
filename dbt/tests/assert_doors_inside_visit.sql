-- Doors cannot open before the bus reached the stop or close after it left.
select journey_id, stop_id, arrived_ts, doors_opened_ts, doors_closed_ts, departed_ts
from {{ ref('int_stop_visits') }}
where (doors_opened_ts < arrived_ts - interval 30 seconds)
   or (doors_closed_ts > departed_ts + interval 30 seconds)
