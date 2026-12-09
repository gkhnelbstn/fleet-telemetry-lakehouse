-- One row per journey and stop with a departure: how late the bus left against the
-- timetable. Incremental with a Delta MERGE on (journey_id, stop_id); each run rebuilds
-- the latest operating days only, so events that arrive late still update their visit.
{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key=['journey_id', 'stop_id'],
        file_format='delta'
    )
}}

select
    v.journey_id,
    v.stop_id,
    v.visit_seq,
    v.route_id,
    v.route_name,
    v.direction_id,
    v.operating_day,
    v.journey_start_time,
    v.vehicle_id,
    v.scheduled_departure_ts,
    v.departure_ts,
    hour(from_utc_timestamp(v.scheduled_departure_ts, 'Europe/Helsinki')) as local_hour,
    v.departure_delay_s,
    v.departure_delay_s between -{{ var('on_time_early_s') }} and {{ var('on_time_late_s') }}
        as is_on_time,
    v.served,
    v.doors_open_s,
    current_timestamp() as updated_at
from {{ ref('int_stop_visits') }} as v
where v.departure_ts is not null
  and v.scheduled_departure_ts is not null
{% if is_incremental() %}
  and v.operating_day >= (
      select date_sub(max(operating_day), {{ var('late_data_lookback_days') }}) from {{ this }}
  )
{% endif %}
