-- Hourly roll-up of the streaming 5-minute table: the batch layer reading what the
-- streaming job wrote, through the same catalog.
select
    route_id,
    direction_id,
    date_trunc('HOUR', window_start) as hour_start_utc,
    max(vehicles) as max_vehicles,
    sum(positions) as positions,
    round(sum(avg_delay_s * positions) / sum(positions), 1) as avg_delay_s,
    round(sum(share_over_3min_late * positions) / sum(positions), 3) as share_over_3min_late
from {{ source('gold_streaming', 'route_delay_5min') }}
group by route_id, direction_id, date_trunc('HOUR', window_start)
