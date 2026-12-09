-- Punctuality per route, direction and local hour of the scheduled departure.
select
    d.route_name,
    d.direction_id,
    d.operating_day,
    d.local_hour,
    count(*) as departures,
    round(avg(case when d.is_on_time then 1.0 else 0.0 end), 4) as on_time_share,
    round(avg(case when d.departure_delay_s > {{ var('on_time_late_s') }} then 1.0 else 0.0 end), 4)
        as late_share,
    round(avg(case when d.departure_delay_s < -{{ var('on_time_early_s') }} then 1.0 else 0.0 end), 4)
        as early_share,
    round(avg(d.departure_delay_s), 1) as avg_delay_s,
    percentile_approx(d.departure_delay_s, 0.9) as p90_delay_s
from {{ ref('fct_stop_departures') }} as d
group by d.route_name, d.direction_id, d.operating_day, d.local_hour
