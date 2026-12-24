-- Факт для BI: поездки, агрегированные до «день × час × зона посадки × способ оплаты».
-- Миллионы поездок сжимаются в сотни тысяч строк — Power BI импортирует это быстро.
-- Храним суммы, а не средние: среднее от средних врёт, BI сам делит сумму на число поездок.
select
    pickup_at::date                    as trip_date,
    extract(hour from pickup_at)::int  as hour_of_day,
    pickup_zone_id,
    payment_type_id,
    count(*)                           as trips,
    sum(passenger_count)               as passengers,
    count(passenger_count)             as trips_with_passengers,  -- у Flex Fare число пассажиров неизвестно
    sum(total_amount)                  as revenue,
    sum(fare_amount)                   as fare_amount,
    sum(tip_amount)                    as tip_amount,
    sum(trip_distance_miles)           as distance_miles,
    sum(trip_duration_min)             as duration_min
from {{ ref('stg_yellow_trips') }}
group by 1, 2, 3, 4
