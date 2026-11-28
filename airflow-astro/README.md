# Airflow with the Astro CLI

The course does orchestration in Kestra ([`../kestra`](../kestra)). I rebuilt the same flows as Airflow DAGs here, to compare the two tools on the same pipelines.

## DAGs

| DAG | Kestra flow it matches | What it does |
|---|---|---|
| `01_hello_world` | `01_hello_world.yaml` | First DAG: tasks, logging and parameters |
| `02_python` | `02_python.yaml` | Calls the Docker Hub API and logs an image's pull count |
| `03_getting_started_data_pipeline` | `03_getting_started_data_pipeline.yaml` | Pulls products from an API, keeps the chosen columns and gets the average price per brand with DuckDB |
| `04_postgres_taxi` | `04_postgres_taxi.yaml` | Loads a month of yellow or green taxi data into Postgres |
| `06_gcp_kv` | `06_gcp_kv.yaml` | Placeholder: in Airflow the GCP settings are set as Variables from the terminal |
| `07_gcp_setup` | `07_gcp_setup.yaml` | Creates the GCS bucket and BigQuery dataset |
| `08_gcp_taxi` | `08_gcp_taxi.yaml` | Downloads a month of taxi data, uploads it to GCS and loads it into BigQuery |

`08_gcp_taxi` takes the taxi type, year and month as run parameters, passes file names between tasks with XCom, and retries the GCS upload with a timeout. The `e01` to `e03` DAGs are smaller exercises.

## Run it

Needs the [Astro CLI](https://www.astronomer.io/docs/astro/cli/install-cli) and Docker.

```bash
astro dev start        # UI on http://localhost:8080
```

For the GCP DAGs, add a `google_cloud_default` connection and set the Variables: `airflow variables set GCP_BUCKET_NAME ...` and `airflow variables set GCP_DATASET ...`.
