-- Измерение: зоны такси TLC (265 зон + районы). Источник — официальный taxi_zone_lookup.csv.
select
    location_id as zone_id,
    borough,
    zone        as zone_name,
    service_zone
from {{ ref('taxi_zone_lookup') }}
