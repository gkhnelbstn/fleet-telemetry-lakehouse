-- At least 95% of the stop ids the vehicles report must exist in the GTFS stops. Fewer
-- means the GTFS load is stale or failed, and stop names in the marts will be missing.
with ids as (
    select distinct e.stop_id, s.stop_id is not null as found
    from {{ source('silver', 'stop_events') }} as e
    left join {{ source('silver', 'stops') }} as s on e.stop_id = s.stop_id
)

select count(*) as stop_ids, avg(case when found then 1.0 else 0.0 end) as share_found
from ids
having count(*) > 0 and avg(case when found then 1.0 else 0.0 end) < 0.95
