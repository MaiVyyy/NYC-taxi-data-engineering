#!/usr/bin/env bash
set -euo pipefail

cd /app

dbt deps

COMMAND="${DBT_COMMAND:-run}"

if [[ "$COMMAND" == "run" ]]; then
    dbt run
elif [[ "$COMMAND" == "test" ]]; then
    dbt test
else
    dbt "$COMMAND"
fi
