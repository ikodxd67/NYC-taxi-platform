-- Витрина: статистика по зонам посадки (топ-районы по выручке).
select
    pickup_zone_id,
    count(*)                 as trips,
    sum(total_amount)        as revenue,
    avg(total_amount)        as avg_check,
    avg(trip_distance_miles) as avg_distance_miles
from {{ ref('stg_yellow_trips') }}
group by 1
