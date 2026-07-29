#!/usr/bin/env python3
"""One-line progress snapshot for the watchdog heartbeat."""
import lancedb, duckdb
db = lancedb.connect('/mnt/projects/Deathstar-Lakehouse/lance/Bartholdi')
t = db.open_table('listing_observation')
c = duckdb.connect()
c.register('o', t.to_lance().to_table(
    columns=['crawl_partition', 'image_count', 'source_listing_id', 'source_domain']))


def q(sql):
    return c.sql(sql).fetchone()[0]


fot = q("SELECT count(DISTINCT source_listing_id) FROM o WHERE source_domain='fotocasa.es'")
pis = q("SELECT count(DISTINCT source_listing_id) FROM o WHERE source_domain='pisos.com'")
par = q("SELECT count(DISTINCT crawl_partition) FROM o WHERE crawl_partition<>''")
img = q("SELECT count(*) FROM o WHERE image_count>0")
import shutil
pj = shutil.disk_usage('/mnt/projects')
ct = shutil.disk_usage('/mnt/coldtier')
print(f"obs={t.count_rows():,} fotocasa={fot:,}/14,678 pisos={pis:,}/7,037 "
      f"parts={par}/84 imgs={img:,} "
      f"disk_projects={pj.free // 2**30}G disk_cold={ct.free // 2**30}G")
if pj.free < 15 * 2**30 or ct.free < 15 * 2**30:
    print("ERROR disk below 15G, writes at risk")
