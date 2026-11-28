# Airflow on Docker Compose

Apache Airflow 3 running with the official Docker Compose setup: CeleryExecutor, Postgres for metadata, Redis as the broker and Flower to watch the workers. I set this up to compare a plain Airflow deployment with the Astro CLI version in [`../airflow-astro`](../airflow-astro).

## What's here

- `docker-compose.yaml`: API server, scheduler, DAG processor, Celery worker, triggerer, Flower, Postgres and Redis.
- `config/airflow.cfg`: Airflow configuration mounted into the containers.
- `dags/`: small DAGs to learn the Airflow 3 Task SDK, for example `example_03`, a daily DAG that creates a file, checks it exists and reads it back with `@task.bash` and `@task`.

The real taxi pipelines live in the Astro project.

## Run it

```bash
docker compose up airflow-init
docker compose up -d
# UI on http://localhost:8080
```
