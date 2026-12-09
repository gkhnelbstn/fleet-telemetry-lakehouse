-- Bus bunching per route and direction: how often a bus leaves a stop right behind the
-- previous one (headway under bunching_ratio of the timetable), which leaves a long gap
-- behind both and crowds the first.
select
    route_name,
    direction_id,
    count(*) as headways,
    round(avg(case when is_bunched then 1.0 else 0.0 end), 4) as bunched_share,
    round(avg(headway_s / scheduled_headway_s), 3) as avg_headway_ratio,
    round(stddev(headway_s / scheduled_headway_s), 3) as headway_ratio_stddev
from {{ ref('fct_headways') }}
group by route_name, direction_id
