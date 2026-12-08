#!/usr/bin/env bash

set -euo pipefail

PROJECT_ID="project-10ac8fd3-a322-4114-ab1"
REGION="us-central1"
WORKDIR="$HOME/nyc-taxi-streaming"

SUBSCRIPTION="nyc-taxi-dataflow-sub"
CDC_BUCKET="gs://${PROJECT_ID}-cdc"
DATA_BUCKET="gs://${PROJECT_ID}-data-lake"

DATAFLOW_SA="dataflow-streaming-sa@${PROJECT_ID}.iam.gserviceaccount.com"

cd "$WORKDIR/dataflow"

echo "========================================"
echo " DATAFLOW PREFLIGHT — NO DEPLOY"
echo "========================================"

echo
echo "1. Source files"

test -s stream_pipeline.py
echo "PASS: stream_pipeline.py"

test -s requirements.txt
echo "PASS: requirements.txt"

python -m py_compile stream_pipeline.py
echo "PASS: Python syntax"

echo
echo "2. Local test checkpoint"

grep -q \
  "BEAM_DIRECTRUNNER_TEST_PASS" \
  "$WORKDIR/evidence/beam_directrunner_test.txt"

echo "PASS: DirectRunner"

echo
echo "3. Service account"

gcloud iam service-accounts describe \
  "$DATAFLOW_SA" \
  --project="$PROJECT_ID" \
  --format="value(email)" \
  >/dev/null

echo "PASS: Dataflow service account"

echo
echo "4. Pub/Sub subscription"

gcloud pubsub subscriptions describe \
  "$SUBSCRIPTION" \
  --project="$PROJECT_ID" \
  --format="value(name)" \
  >/dev/null

echo "PASS: Pub/Sub subscription"

echo
echo "5. Storage buckets"

gcloud storage buckets describe \
  "$CDC_BUCKET" \
  --project="$PROJECT_ID" \
  --format="value(name)" \
  >/dev/null

echo "PASS: CDC bucket"

gcloud storage buckets describe \
  "$DATA_BUCKET" \
  --project="$PROJECT_ID" \
  --format="value(name)" \
  >/dev/null

echo "PASS: Data Lake bucket"

echo
echo "6. BigQuery tables"

bq show \
  --project_id="$PROJECT_ID" \
  "${PROJECT_ID}:nyc_taxi_realtime.realtime_taxi_trips" \
  >/dev/null

echo "PASS: realtime_taxi_trips"

bq show \
  --project_id="$PROJECT_ID" \
  "${PROJECT_ID}:nyc_taxi_realtime.realtime_taxi_errors" \
  >/dev/null

echo "PASS: realtime_taxi_errors"

echo
echo "7. APIs"

for API in \
  dataflow.googleapis.com \
  compute.googleapis.com \
  pubsub.googleapis.com \
  bigquery.googleapis.com \
  storage.googleapis.com
do
  ENABLED="$(
    gcloud services list \
      --enabled \
      --project="$PROJECT_ID" \
      --filter="config.name=${API}" \
      --format="value(config.name)"
  )"

  if [ "$ENABLED" != "$API" ]; then
    echo "FAIL: API missing — $API"
    exit 1
  fi

  echo "PASS: $API"
done

echo
echo "========================================"
echo "PREFLIGHT_NO_COST_PASS"
echo "No Dataflow job was submitted."
echo "========================================"
