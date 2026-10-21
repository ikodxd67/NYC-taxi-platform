-- Одна строка на «день × час × зона × способ оплаты»: дубль задвоит выручку в дашборде.
select trip_date, hour_of_day, pickup_zone_id, payment_type_id, count(*) as n
from {{ ref('fct_trips_hourly') }}
group by 1, 2, 3, 4
having count(*) > 1
