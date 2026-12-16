#!/bin/sh
# Calls ADS_DOMAIN.SP_LOAD_MEMBER_TIER_HIST through BTEQ. BATCH_ID comes from Azkaban.
set -e
envsubst < bteq/call_sp_load_member_tier_hist.bteq | bteq
