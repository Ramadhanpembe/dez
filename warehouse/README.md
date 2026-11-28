# BigQuery warehouse and BigQuery ML

Taxi data loaded into BigQuery, plus a tip-prediction model trained with BigQuery ML, exported and served outside Google Cloud.

## What's here

- `bqml-model/model`: the BigQuery ML model trained to predict `tip_amount`, exported in TensorFlow SavedModel format.
- `src/warehouse/predict.py`: a Click CLI that reads a trips CSV with Polars, picks the model's features (passenger count, pickup and dropoff zones, payment type, fare, tolls, distance) and sends them to TensorFlow Serving's REST API. It writes the predictions back out as a CSV.
- `Dockerfile` and `entrypoint.sh`: one image that starts TensorFlow Serving with the exported model, waits until the model reports `AVAILABLE`, runs the prediction and shuts the server down.

## Run it

```bash
docker build -t tip-predictor .
./docker-run    # scores data/green_tripdata_2019-01.csv into data/green_tripdata_2019-01_predicted.csv
```
