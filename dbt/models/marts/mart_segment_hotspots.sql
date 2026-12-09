-- Where buses lose time: the stop-to-stop segments where delay grows the most, per route
-- and direction. A positive avg_delay_gained_s means buses fall further behind the
-- timetable on that segment; these are the candidates for bus lanes, signal priority or
-- a timetable change.
select
    s.route_name,
    s.direction_id,
    s.from_stop_id,
    f.stop_name as from_stop_name,
    s.to_stop_id,
    t.stop_name as to_stop_name,
    count(*) as runs,
    round(avg(s.delay_gained_s), 1) as avg_delay_gained_s,
    percentile_approx(s.delay_gained_s, 0.9) as p90_delay_gained_s,
    round(avg(s.run_s), 1) as avg_run_s,
    round(avg(s.scheduled_run_s), 1) as avg_scheduled_run_s,
    round(sum(s.delay_gained_s) / 60.0, 1) as total_minutes_lost
from {{ ref('fct_segment_runs') }} as s
left join {{ ref('dim_stop') }} as f on s.from_stop_id = f.stop_id
left join {{ ref('dim_stop') }} as t on s.to_stop_id = t.stop_id
group by s.route_name, s.direction_id, s.from_stop_id, f.stop_name, s.to_stop_id, t.stop_name
having count(*) >= {{ var('hotspot_min_runs') }}
