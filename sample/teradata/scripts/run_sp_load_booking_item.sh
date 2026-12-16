#!/bin/sh
# Calls DM_ORDER.SP_LOAD_BOOKING_ITEM through BTEQ. BATCH_ID and RUN_DATE come from Azkaban.
set -e
envsubst < sample/teradata/bteq/call_sp_load_booking_item.bteq | bteq
