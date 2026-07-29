#!/bin/bash
# Image backfill. Pages are already in the coldtier cache so this costs only the
# CDN image fetches. Images are what the matcher actually runs on: without them
# a pair falls back to geometry, which describes a market segment, not a property.
cd /mnt/projects/dev/barcelona-re
V=/mnt/projects/Deathstar-Lakehouse/.venv/bin/python
while pgrep -f "agents.run --source" > /dev/null; do sleep 30; done   # don't double-write
for s in fotocasa pisos habitaclia; do
  $V -m agents.run --source $s --transaction sale --pages 480 --images --max-images 3 \
     > logs/${s}_images.log 2>&1
  echo "images done: $s"
done
echo "IMAGE BACKFILL COMPLETE"
