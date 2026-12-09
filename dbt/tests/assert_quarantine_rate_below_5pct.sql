-- Cross-layer check: under 5% of the raw HFP messages may fail the silver rules. More means
-- HSL changed the feed or a rule is wrong, and someone should look before trusting gold.
with counts as (
    select
        (select count(*) from {{ source('bronze', 'hfp_raw') }}) as raw_messages,
        (select count(*) from {{ source('silver', 'quarantine') }}) as quarantined
)

select raw_messages, quarantined
from counts
where raw_messages > 0 and quarantined > 0.05 * raw_messages
