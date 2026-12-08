#!/usr/bin/env bash

set -euo pipefail

PROJECT_ID="project-10ac8fd3-a322-4114-ab1"
REGION="us-central1"
WORKDIR="$HOME/nyc-taxi-streaming"

SUBSCRIPTION="nyc-taxi-dataflow-sub"
CDC_BUCKET="project-10ac8fd3-a322-4114-ab1-cdc"
DATA_BUCKET="gs://${PROJECT_ID}-data-lake"

DATAFLOW_SA="dataflow-streaming-sa@${PROJECT_ID}.iam.gserviceaccount.com"

INPUT_SUBSCRIPTION="projects/${PROJECT_ID}/subscriptions/${SUBSCRIPTION}"

OUTPUT_TABLE="${PROJECT_ID}:nyc_taxi_realtime.realtime_taxi_trips"

ERROR_TABLE="${PROJECT_ID}:nyc_taxi_realtime.realtime_taxi_errors"

STAGING_LOCATION="${DATA_BUCKET}/dataflow/staging"
TEMP_LOCATION="${DATA_BUCKET}/dataflow/temp"

JOB_NAME="nyc-taxi-stream-$(date +%Y%m%d-%H%M%S)"

cd "$WORKDIR/dataflow"

source .venv/bin/activate

echo "================================================"
echo "WARNING: THIS COMMAND CREATES A BILLABLE JOB"
echo "================================================"
echo
echo "JOB_NAME=${JOB_NAME}"
echo "REGION=${REGION}"
echo "WORKER_SERVICE_ACCOUNT=${DATAFLOW_SA}"
echo "WORKERS=1"
echo

read -r -p \
  "Type DEPLOY to start the billable Dataflow job: " \
  CONFIRM

if [ "$CONFIRM" != "DEPLOY" ]; then
  echo "DEPLOY_CANCELLED"
  exit 0
fi

echo "$JOB_NAME" \
  > "$WORKDIR/evidence/latest_dataflow_job_name.txt"

python stream_pipeline.py \
  --runner=DataflowRunner \
  --project="$PROJECT_ID" \
  --region="$REGION" \
  --machine_type=e2-standard-2 \
  --job_name="$JOB_NAME" \
  --temp_location="$TEMP_LOCATION" \
  --staging_location="$STAGING_LOCATION" \
  --service_account_email="$DATAFLOW_SA" \
  --input_subscription="$INPUT_SUBSCRIPTION" \
  --output_table="$OUTPUT_TABLE" \
  --error_table="$ERROR_TABLE" \
  --allowed_bucket="$CDC_BUCKET" \
  --requirements_file=requirements.txt \
  --num_workers=1 \
  --max_num_workers=1 \
  --autoscaling_algorithm=NONE \
  --streaming
