-- Витрина: спрос по часам суток и дням недели (профиль нагрузки города).
select
    extract(dow from pickup_at)::int   as day_of_week,
    extract(hour from pickup_at)::int  as hour_of_day,
    count(*)                           as trips,
    avg(total_amount)                  as avg_check,
    avg(trip_duration_min)             as avg_duration_min
from {{ ref('stg_yellow_trips') }}
group by 1, 2
