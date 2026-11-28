# Containerized ingestion pipeline

Loads a month of NYC yellow taxi trips into PostgreSQL, in chunks, from a Docker container.

## What's here

- `src/pipeline/ingest_data.py`: a Click CLI that streams `yellow_tripdata_<year>-<month>.csv.gz` from the DataTalksClub mirror with pandas, 100k rows at a time, and writes it to Postgres through SQLAlchemy. Column types are set up front so the table schema is right from the first chunk.
- `Dockerfile`: packages the script with uv, so the ingestion runs as `taxi_ingest` on the same Docker network as the database.
- `docker-compose.yaml`: Postgres 18 and pgAdmin, with named volumes so the data survives restarts.
- `commands`: the `docker run` commands I used before moving to Compose.
- `notebook.ipynb`, `zones.ipynb`: exploring the trip data and loading the taxi zone lookup.

## Run it

```bash
docker compose up -d                      # Postgres on 5432, pgAdmin on 8085
docker build -t taxi_ingest:v001 .
docker run -it --rm --network=pipeline_default taxi_ingest:v001 \
  -u root -q root -h pgdatabase -d ny_taxi -y 2021 -m 1 -t yellow_taxi_data
```
