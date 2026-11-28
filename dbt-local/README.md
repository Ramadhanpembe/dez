# dbt: taxi trips analytics models

A dbt project on PostgreSQL that turns the raw green and yellow taxi tables into a tested star schema.

## Models

```
staging/        stg_green_tripdata, stg_yellow_tripdata   clean, rename and type the raw columns
intermediate/   int_trips_union, int_trips                one table for both taxi types, with a trip_id
marts/          fct_trips                                 incremental fact table on trip_id
                dim_zones, dim_vendors                    lookup dimensions
```

`fct_trips` is incremental, so reruns only process new trips. It joins pickup and dropoff zone names in from `dim_zones`.

- **Macros:** `get_trip_duration_minutes`, `get_payment_type_description` and `get_vendor_data` keep repeated SQL in one place.
- **Tests:** `tests/t_fare_amount.sql` fails the build if any trip has a fare of 0 or less.

## Run it

Needs a `profiles.yml` pointing at the Postgres database from [`../pipeline`](../pipeline).

```bash
uv sync
uv run dbt deps
uv run dbt build     # run models and tests
```
