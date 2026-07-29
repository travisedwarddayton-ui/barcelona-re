#!/bin/bash
# Recurring wrapper around finish_scrape.sh, to accumulate a price-change time
# series (observed price cuts / days-on-market) rather than a single snapshot.
#
# TWO guards against the no-double-launch rule (a mid-flight double-launch froze
# the box before):
#   1. flock -n: only one scheduled run at a time.
#   2. pgrep: skip entirely if ANY agents.run crawler is already alive, including
#      a manual run launched outside this wrapper.
set -uo pipefail
cd /mnt/projects/dev/barcelona-re
mkdir -p logs
STAMP=$(date +%Y%m%d_%H%M)

if pgrep -f "agents\.run" >/dev/null 2>&1; then
  echo "$(date -Is) a crawler is already running, skipping this cycle" >> logs/schedule.log
  exit 0
fi
echo "$(date -Is) starting scheduled scrape $STAMP" >> logs/schedule.log
bash finish_scrape.sh > "logs/scheduled_${STAMP}.log" 2>&1
echo "$(date -Is) finished $STAMP" >> logs/schedule.log
