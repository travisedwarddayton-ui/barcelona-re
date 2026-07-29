#!/bin/bash
# Sale only. fotocasa's rent path is serving an interruption page, so it is parked
# rather than hammered. DO NOT alter the lakehouse schema while this runs: adding a
# non-nullable column mid-flight killed both crawlers on their next merge_insert.
cd /mnt/projects/dev/barcelona-re
V=/mnt/projects/Deathstar-Lakehouse/.venv/bin/python
$V -m agents.run --source fotocasa --transaction sale --pages 40 --images --max-images 3 \
   > logs/fotocasa_sale_part.log 2>&1
echo "fotocasa sale done"
$V -m agents.run --source pisos --transaction sale --pages 40 --images --max-images 3 \
   > logs/pisos_sale_part.log 2>&1
echo "pisos sale done"
$V etl/coverage.py --gaps > logs/coverage.log 2>&1
echo "COVERAGE MEASURED"
$V etl/build_listings_fact.py > logs/fact_rebuild.log 2>&1
echo "FACT REBUILT"
