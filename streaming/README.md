# Stream processing: Kafka (Redpanda) and Flink

Taxi rides streamed through Redpanda, a Kafka-compatible broker, then processed by PyFlink and stored in PostgreSQL.

## What's here

- `src/producers/producer.py`: replays NYC taxi trips into the `rides` topic.
- `src/producers/producer_realtime.py`: generates rides in real time from the busiest real pickup zones (JFK, LaGuardia, Midtown, Times Square...).
- `src/consumers/consumer.py` and `consumer_postgres.py`: plain Python Kafka consumers, the second writing each ride to Postgres.
- `src/job/pass_through_job.py`: a Flink job that reads `rides` and writes every event to Postgres.
- `src/job/aggregation_job.py`: a Flink SQL job with 1-hour tumbling windows on event time (5-second watermark). It counts trips and sums revenue per pickup zone and upserts the results into Postgres.
- `src/models.py`: the `Ride` dataclass and its JSON serializers, shared by producers and consumers.
- `docker-compose.yml`: Redpanda, Postgres, pgAdmin and a Flink cluster (job manager, task manager, SQL client).

## Run it

```bash
docker compose up -d
uv run python src/producers/producer_realtime.py
docker compose exec jobmanager ./bin/flink run -py /opt/src/job/aggregation_job.py
```

Results land in the `processed_events_aggregated` table.
