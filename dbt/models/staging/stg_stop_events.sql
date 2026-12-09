select
    event_id,
    event_type,
    event_ts,
    transport_mode,
    vehicle_id,
    route_id,
    route_name,
    direction_id,
    operating_day,
    journey_start_time,
    journey_id,
    stop_id,
    delay_s,
    scheduled_arrival_ts,
    scheduled_departure_ts
from {{ source('silver', 'stop_events') }}
