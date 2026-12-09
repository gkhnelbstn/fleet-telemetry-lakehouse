-- One row per bus run between two consecutive stops of a journey: how long it took, how
-- long the timetable allows, and how much delay the bus gained (or recovered) on the way.
with ordered as (
    select
        *,
        lag(stop_id) over w as from_stop_id,
        lag(departure_ts) over w as from_departure_ts,
        lag(scheduled_departure_ts) over w as from_scheduled_departure_ts,
        lag(departure_delay_s) over w as from_delay_s,
        lag(visit_seq) over w as from_visit_seq
    from {{ ref('fct_stop_departures') }}
    window w as (partition by journey_id order by visit_seq)
)

select
    journey_id,
    route_id,
    route_name,
    direction_id,
    operating_day,
    local_hour,
    from_stop_id,
    stop_id as to_stop_id,
    timestampdiff(SECOND, from_departure_ts, departure_ts) as run_s,
    timestampdiff(SECOND, from_scheduled_departure_ts, scheduled_departure_ts) as scheduled_run_s,
    departure_delay_s - from_delay_s as delay_gained_s
from ordered
-- consecutive stops only: a gap in the events would merge two segments into one
where from_stop_id is not null
  and visit_seq = from_visit_seq + 1
  -- HFP detects stops from GPS; now and then a departure is detected before the previous
  -- one (seen once in the recorded sample). A negative run time is a detection error.
  and departure_ts >= from_departure_ts
