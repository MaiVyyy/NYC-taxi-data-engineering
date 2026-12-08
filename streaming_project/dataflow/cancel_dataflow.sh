#!/usr/bin/env bash

set -euo pipefail

PROJECT_ID="project-10ac8fd3-a322-4114-ab1"
REGION="us-central1"

JOB_ID="${1:-}"

if [ -z "$JOB_ID" ]; then
  echo "Usage:"
  echo "  ./cancel_dataflow.sh DATAFLOW_JOB_ID"
  exit 1
fi

echo "Cancelling Dataflow job: $JOB_ID"

gcloud dataflow jobs cancel \
  "$JOB_ID" \
  --project="$PROJECT_ID" \
  --region="$REGION"

echo "CANCEL_REQUEST_SENT"
