#!/bin/bash
# Breadth first: listings without images. Pages land in the coldtier cache, so the
# image backfill pass re-reads them for free instead of re-fetching.
cd /mnt/projects/dev/barcelona-re
V=/mnt/projects/Deathstar-Lakehouse/.venv/bin/python
run(){ $V -m agents.run --source "$1" --transaction "$2" --pages "$3" > "logs/$1_$2.log" 2>&1; echo "done $1 $2"; }
run fotocasa   sale      480 &
run habitaclia sale      300 &
run pisos      sale      250 &
wait
run fotocasa   rent_long 200 &
run habitaclia rent_long 200 &
run pisos      rent_long 150 &
wait
echo "ALL DONE"
