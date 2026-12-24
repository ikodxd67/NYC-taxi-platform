-- Поездки без числа пассажиров остаются в факте, но не входят в знаменатель среднего.
with fact as (
    select sum(trips) as trips, sum(trips_with_passengers) as known from {{ ref('fct_trips_hourly') }}
),
src as (
    select count(*) as trips, count(*) filter (where passenger_count is not null) as known
    from {{ ref('stg_yellow_trips') }}
)
select * from fact, src
where fact.trips is distinct from src.trips or fact.known is distinct from src.known
