-- Delay gained on the segments of a journey must add up to the change in delay between
-- its first and last observed stop (a check that consecutive-stop logic has no gaps).
with journey as (
    select
        journey_id,
        max_by(departure_delay_s, visit_seq) - min_by(departure_delay_s, visit_seq) as delta_s,
        max(visit_seq) - min(visit_seq) as span
    from {{ ref('fct_stop_departures') }}
    group by journey_id
),

segments as (
    select journey_id, sum(delay_gained_s) as gained_s, count(*) as n
    from {{ ref('fct_segment_runs') }}
    group by journey_id
)

select j.journey_id, j.delta_s, s.gained_s
from journey as j
inner join segments as s on j.journey_id = s.journey_id
where s.n = j.span and j.delta_s != s.gained_s
