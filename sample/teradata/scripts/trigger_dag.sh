#!/bin/sh
# Triggers an Airflow DAG that copies a Teradata table to the lakehouse.
# Usage: trigger_dag.sh <dag_id>. AIRFLOW_URL and AIRFLOW_TOKEN come from the environment.
set -e
DAG_ID="$1"
curl -sf -X POST "$AIRFLOW_URL/api/v1/dags/$DAG_ID/dagRuns" \
     -H "Authorization: Bearer $AIRFLOW_TOKEN" -H "Content-Type: application/json" \
     -d "{\"conf\": {\"batch_id\": \"$BATCH_ID\"}}"
