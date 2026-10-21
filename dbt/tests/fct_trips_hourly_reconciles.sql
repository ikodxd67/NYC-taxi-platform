-- Сверка: агрегация не теряет и не плодит поездки и деньги относительно staging.
with fact as (
    select sum(trips) as trips, round(sum(revenue), 2) as revenue from {{ ref('fct_trips_hourly') }}
),
src as (
    select count(*) as trips, round(sum(total_amount), 2) as revenue from {{ ref('stg_yellow_trips') }}
)
select * from fact, src
where fact.trips <> src.trips or fact.revenue <> src.revenue
