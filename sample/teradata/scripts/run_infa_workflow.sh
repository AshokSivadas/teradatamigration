#!/bin/sh
# Starts an Informatica workflow and waits for it to finish.
# Usage: run_infa_workflow.sh <folder> <workflow>
# INFA_DOMAIN, INFA_SERVICE, INFA_USER and INFA_PASSWORD come from the environment.
set -e
FOLDER="$1"
WORKFLOW="$2"
pmcmd startworkflow -sv "$INFA_SERVICE" -d "$INFA_DOMAIN" -u "$INFA_USER" -p "$INFA_PASSWORD" \
      -f "$FOLDER" -paramfile "$PMRootDir/params/${WORKFLOW}.par" -wait "$WORKFLOW"
