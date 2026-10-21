-- Staging: переименование и приведение сырых поездок к аналитическим именам.
select
    tpep_pickup_datetime::timestamp   as pickup_at,
    tpep_dropoff_datetime::timestamp  as dropoff_at,
    passenger_count::int              as passenger_count,
    trip_distance::numeric            as trip_distance_miles,
    pulocationid::int                 as pickup_zone_id,
    dolocationid::int                 as dropoff_zone_id,
    payment_type::int                 as payment_type_id,
    ratecodeid::int                   as rate_code_id,
    fare_amount::numeric              as fare_amount,
    tip_amount::numeric               as tip_amount,
    total_amount::numeric             as total_amount,
    trip_duration_min::numeric        as trip_duration_min
from {{ source('raw', 'yellow_trips') }}
