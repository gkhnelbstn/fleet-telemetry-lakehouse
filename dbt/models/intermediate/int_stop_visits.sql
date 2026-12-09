-- One row per journey and stop: what the vehicle did there and when, against the timetable.
-- HFP reports a stop visit as a sequence: ARR (enters the stop radius), ARS (arrives),
-- DOO / DOC (doors open / close), PDE (ready to depart), DEP (leaves the radius), or PAS
-- if it drove past without stopping. Every one of them carries the timetable times
-- (ttarr / ttdep) for that stop.
with visits as (
    select
        journey_id,
        stop_id,
        any_value(route_id) as route_id,
        any_value(route_name) as route_name,
        any_value(direction_id) as direction_id,
        any_value(operating_day) as operating_day,
        any_value(journey_start_time) as journey_start_time,
        any_value(vehicle_id) as vehicle_id,
        max(scheduled_arrival_ts) as scheduled_arrival_ts,
        max(scheduled_departure_ts) as scheduled_departure_ts,
        min(case when event_type = 'ARR' then event_ts end) as arrived_ts,
        min(case when event_type = 'DOO' then event_ts end) as doors_opened_ts,
        max(case when event_type = 'DOC' then event_ts end) as doors_closed_ts,
        max(case when event_type = 'DEP' then event_ts end) as departed_ts,
        max(case when event_type = 'PAS' then event_ts end) as passed_ts,
        count_if(event_type = 'DOO') > 0 as served
    from {{ ref('stg_stop_events') }}
    group by journey_id, stop_id
)

select
    *,
    coalesce(departed_ts, passed_ts) as departure_ts,
    timestampdiff(SECOND, scheduled_departure_ts, coalesce(departed_ts, passed_ts))
        as departure_delay_s,
    timestampdiff(SECOND, doors_opened_ts, doors_closed_ts) as doors_open_s,
    row_number() over (
        partition by journey_id
        order by scheduled_departure_ts, coalesce(departed_ts, passed_ts, arrived_ts)
    ) as visit_seq
from visits
