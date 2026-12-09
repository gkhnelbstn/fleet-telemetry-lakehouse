-- The time between two buses of the same route and direction leaving the same stop,
-- next to the time the timetable puts between them.
with ordered as (
    select
        route_id,
        route_name,
        direction_id,
        operating_day,
        stop_id,
        journey_id,
        local_hour,
        departure_ts,
        scheduled_departure_ts,
        lag(departure_ts) over w as prev_departure_ts,
        lag(scheduled_departure_ts) over w as prev_scheduled_departure_ts,
        lag(journey_id) over w as prev_journey_id
    from {{ ref('fct_stop_departures') }}
    window w as (
        partition by route_id, direction_id, operating_day, stop_id
        order by scheduled_departure_ts
    )
)

select
    *,
    timestampdiff(SECOND, prev_departure_ts, departure_ts) as headway_s,
    timestampdiff(SECOND, prev_scheduled_departure_ts, scheduled_departure_ts)
        as scheduled_headway_s,
    timestampdiff(SECOND, prev_departure_ts, departure_ts)
        < {{ var('bunching_ratio') }}
          * timestampdiff(SECOND, prev_scheduled_departure_ts, scheduled_departure_ts)
        as is_bunched
from ordered
where prev_journey_id is not null
  and timestampdiff(SECOND, prev_scheduled_departure_ts, scheduled_departure_ts)
      between 60 and 1800
