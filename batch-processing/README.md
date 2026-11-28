# Batch processing with Spark

PySpark on the NYC taxi data, run locally.

## What's here

- `download_data.sh <taxi_type> <year>`: downloads 12 months of yellow or green trip data into `data/raw/<type>/<year>/<month>/`.
- `test_spark.py`: checks the local Spark install works.
- `notebooks/`:
  - `first_look.ipynb`: reading the CSVs, setting a schema, writing partitioned parquet
  - `preparing_taxi_data.ipynb`: converting a full year of both taxi types to parquet
  - `dataframes.ipynb`: DataFrame transformations and actions, UDFs
  - `sql_with_spark.ipynb`: the same revenue report written in Spark SQL
  - `operations_on_spark_rdds.ipynb`: the same kind of report with the lower-level RDD API (map, reduceByKey, mapPartitions)

## Run it

Needs Java installed for Spark.

```bash
uv sync
./download_data.sh green 2020
uv run python test_spark.py
uv run jupyter lab
```
