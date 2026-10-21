-- Измерение: календарь на весь период поездок (без дыр, даже если в какой-то день поездок нет).
with bounds as (
    select min(pickup_at)::date as first_day, max(pickup_at)::date as last_day
    from {{ ref('stg_yellow_trips') }}
)

select
    d::date                                  as date_day,
    extract(year from d)::int                as year,
    extract(month from d)::int               as month,
    to_char(d, 'YYYY-MM')                    as year_month,
    to_char(d, 'Mon')                        as month_name,
    extract(day from d)::int                 as day_of_month,
    extract(isodow from d)::int              as day_of_week,   -- 1 = понедельник
    to_char(d, 'Dy')                         as day_name,
    extract(isodow from d) in (6, 7)         as is_weekend
from bounds, generate_series(bounds.first_day, bounds.last_day, interval '1 day') as d
