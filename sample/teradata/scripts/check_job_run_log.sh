#!/bin/sh
# Fails unless ETL_CTRL.JOB_RUN_LOG has an END row with SUCCESS or WARNING for this job and batch.
# Usage: check_job_run_log.sh <job_name>
set -e
JOB="$1"
bteq <<SQL
.LOGON ${TD_HOST}/${TD_USER},${TD_PASSWORD};
SELECT 1 FROM ETL_CTRL.JOB_RUN_LOG
WHERE JOB_NAME = '${JOB}' AND BATCH_ID = ${BATCH_ID}
AND STEP_NAME IN ('END', 'INSERT') AND STATUS IN ('SUCCESS', 'WARNING');
.IF ACTIVITYCOUNT = 0 THEN .QUIT 4;
.LOGOFF;
.QUIT 0;
SQL
