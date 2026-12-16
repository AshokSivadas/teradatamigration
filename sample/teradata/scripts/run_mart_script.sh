#!/bin/sh
# Runs a mart BTEQ script, then refreshes the BI extract for that mart table.
# Usage: run_mart_script.sh <name>   (runs bteq/<name>.bteq)
set -e
NAME="$1"
envsubst < "bteq/${NAME}.bteq" | bteq
sh scripts/trigger_dag.sh dag_bi_extract_${NAME}
