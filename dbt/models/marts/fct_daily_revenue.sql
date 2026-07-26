-- Витрина: выручка и активность по дням.
select
    date_trunc('day', pickup_at)::date as trip_date,
    count(*)                           as trips,
    sum(total_amount)                  as revenue,
    avg(total_amount)                  as avg_check,
    sum(tip_amount)                    as tips,
    avg(trip_distance_miles)           as avg_distance_miles,
    avg(trip_duration_min)             as avg_duration_min
from {{ ref('stg_yellow_trips') }}
group by 1
