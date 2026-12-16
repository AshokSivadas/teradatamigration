#!/bin/sh
# Runs one BTEQ file after substituting environment variables (BATCH_ID, RUN_DATE, TD_*).
# Usage: run_bteq.sh <path/to/file.bteq>
set -e
envsubst < "$1" | bteq
