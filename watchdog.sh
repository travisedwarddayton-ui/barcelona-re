#!/bin/bash
# Babysitter for the scrape chain.
#   - restarts the chain if it dies, bounded, because every stage is idempotent
#     and page/image fetches are cached, so a restart costs little
#   - emits one compact heartbeat line per cycle for the Monitor to stream
# Deliberately does NOT touch the lakehouse schema: doing that mid-flight is what
# killed the last two runs.
cd /mnt/projects/dev/barcelona-re
V=/mnt/projects/Deathstar-Lakehouse/.venv/bin/python
HB=logs/heartbeat.log
RESTARTS=0
MAX_RESTARTS=6
: > "$HB"

counts() {
  $V etl/hb_counts.py 2>/dev/null || echo "counts-unavailable"
}

while true; do
  if pgrep -f "finish_scrape" > /dev/null; then
    STATE="running"
  elif grep -q "FACT REBUILT" logs/finish.log 2>/dev/null; then
    echo "DONE chain complete $(counts)" >> "$HB"
    break
  else
    if [ "$RESTARTS" -ge "$MAX_RESTARTS" ]; then
      echo "ERROR giving up after $RESTARTS restarts $(counts)" >> "$HB"
      break
    fi
    RESTARTS=$((RESTARTS+1))
    echo "RESTART attempt $RESTARTS $(counts)" >> "$HB"
    setsid nohup ./finish_scrape.sh >> logs/finish.log 2>&1 < /dev/null &
    sleep 10
    STATE="restarted"
  fi
  # surface any traceback the stage logs picked up since last cycle
  for f in logs/fotocasa_sale_part.log logs/pisos_sale_part.log logs/fact_rebuild.log; do
    if [ -f "$f" ] && [ "$f" -nt logs/heartbeat.log ] && grep -qE "Traceback|RuntimeError|ValueError|Killed" "$f" 2>/dev/null; then
      echo "STAGEFAIL $(basename $f): $(grep -oE '(RuntimeError|ValueError|Killed)[^\"]{0,90}' "$f" | tail -1)" >> "$HB"
    fi
  done
  echo "HEARTBEAT $STATE $(counts)" >> "$HB"
  sleep 600
done
