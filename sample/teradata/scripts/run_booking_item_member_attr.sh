#!/bin/sh
# Runs the BTEQ load, then triggers the lakehouse copy job.
set -e
bteq < sample/teradata/bteq/booking_item_member_attr.bteq
sh sample/teradata/scripts/trigger_dag.sh dag_replicate_td_booking_item_member_attr
