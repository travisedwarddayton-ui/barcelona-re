#!/bin/bash
# Single-instance launcher for the image backfill.
# Guarded like the crawler: flock for this wrapper, plus a python-only process check
# so a bash -c wrapper carrying the script name in its own cmdline cannot self-match
# and false-positive the guard.
cd /mnt/projects/dev/barcelona-re
mkdir -p logs

if ps -eo comm,args --no-headers | awk '$1 ~ /^python/ && /backfill_images\.py/' | grep -q .; then
  echo "$(date -Is) backfill already running, not launching" >> logs/backfill_images.log
  exit 0
fi

exec /usr/bin/flock -n /tmp/bcn-backfill-images.lock \
  /mnt/projects/Deathstar-Lakehouse/.venv/bin/python etl/backfill_images.py "$@" \
  >> logs/backfill_images.log 2>&1
