-- Фикстура для CI: несколько поездок в raw.yellow_trips вместо полного пайплайна.
-- Колонки — как после silver_to_postgres (имена silver, нижний регистр).
create schema if not exists raw;
drop table if exists raw.yellow_trips;
create table raw.yellow_trips (
    tpep_pickup_datetime  timestamp,
    tpep_dropoff_datetime timestamp,
    passenger_count       int,
    trip_distance         double precision,
    ratecodeid            int,
    pulocationid          int,
    dolocationid          int,
    payment_type          int,
    fare_amount           double precision,
    tip_amount            double precision,
    total_amount          double precision,
    trip_duration_min     double precision
);
insert into raw.yellow_trips values
    ('2023-01-01 08:05', '2023-01-01 08:20', 1, 2.1, 1, 161, 237, 1, 12.0, 3.0, 19.3, 15),
    ('2023-01-01 08:40', '2023-01-01 09:10', 2, 8.4, 1, 161, 132, 2, 30.0, 0.0, 35.8, 30),
    ('2023-01-01 23:55', '2023-01-02 00:10', 1, 3.0, 1, 132, 48, 1, 14.0, 2.5, 20.1, 15),
    ('2023-01-03 17:00', '2023-01-03 17:45', 3, 17.2, 2, 132, 1, 1, 70.0, 15.0, 98.4, 45),
    ('2023-01-03 17:10', '2023-01-03 17:25', null, 1.2, null, 161, 162, 0, 9.0, 0.0, 12.5, 15);
