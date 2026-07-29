#!/usr/bin/env python3
"""Canonical geography dimension: ONE hierarchy, not scattered grain tables.

The transcript names three grains in one phrase ("per zip code per street per
area"), so geography cannot be hardcoded to barri. This builds the clean nesting
hierarchy every downstream fact should reference by geo_key at a stated level:

    city  ->  district (10)  ->  barri (73)  ->  seccio_censal (1068)

Postcode is deliberately NOT a level in this tree: it does not nest cleanly
(a postcode spans several barris and a barri spans several postcodes). It stays
a cross-cutting BRIDGE (re_postcode_barri), which is the correct shape for a
many-to-many relationship. dim_geography records the tree; the bridge records
the postcode overlay.

geo_key is unique across levels ("barri:07", "section:2|45") so a single column
can key any fact at any grain, and parent_geo_key lets a query roll up.

Built from real data: the 73 barri polygons (barri + district names, centroids)
and re_facts (the census sections actually observed). Additive merge_insert.
"""
from __future__ import annotations

import datetime as dt
import json
import pathlib
import sys

import lancedb
import numpy as np
import pyarrow as pa

sys.path.insert(0, str(pathlib.Path(__file__).parent))
import bcn_geo                                               # noqa: E402
sys.path.insert(0, "/mnt/projects/Deathstar-Lakehouse")
from lakehouse import sql                                    # noqa: E402

LAKE = pathlib.Path("/mnt/projects/Deathstar-Lakehouse/lance/Bartholdi")
DST = "re_dim_geography"

SCHEMA = pa.schema([
    ("geo_key", pa.string()),            # level:code  -> unique across levels
    ("level", pa.string()),              # city | district | barri | seccio_censal
    ("code", pa.string()),
    ("name", pa.string()),
    ("parent_geo_key", pa.string()),
    ("codi_districte", pa.int32()),
    ("codi_barri", pa.int32()),
    ("lon", pa.float64()),               # centroid where computable
    ("lat", pa.float64()),
    ("computed_at", pa.string()),
])


def centroid(rings):
    allp = np.vstack(rings)
    return float(allp[:, 0].mean()), float(allp[:, 1].mean())


def main() -> None:
    now = dt.datetime.now().astimezone().isoformat(timespec="seconds")
    rows = [dict(geo_key="city:BCN", level="city", code="BCN",
                 name="Barcelona", parent_geo_key="", codi_districte=-1,
                 codi_barri=-1, lon=None, lat=None, computed_at=now)]

    geo = json.loads((pathlib.Path(__file__).parent.parent / "data" / "barris_raw.json").read_text())
    # districts, distinct from the barri file
    dist = {}
    for g in geo:
        dc = int(g["codi_districte"])
        dist.setdefault(dc, g["nom_districte"])
    for dc, dn in sorted(dist.items()):
        rows.append(dict(geo_key=f"district:{dc}", level="district", code=str(dc),
                         name=dn, parent_geo_key="city:BCN", codi_districte=dc,
                         codi_barri=-1, lon=None, lat=None, computed_at=now))
    # barris, with centroid, parented to district
    for g in geo:
        bc = int(g["codi_barri"]); dc = int(g["codi_districte"])
        rings = bcn_geo.parse_wkt(g["geometria_wgs84"])
        lon, lat = centroid(rings) if rings else (None, None)
        rows.append(dict(geo_key=f"barri:{bc}", level="barri", code=str(bc),
                         name=g["nom_barri"], parent_geo_key=f"district:{dc}",
                         codi_districte=dc, codi_barri=bc, lon=lon, lat=lat,
                         computed_at=now))
    # census sections actually observed, parented to barri
    sec = sql("""SELECT DISTINCT codi_barri, seccio_censal, any_value(nom_barri) nb
                 FROM re_facts WHERE seccio_censal >= 0 AND codi_barri > 0
                 GROUP BY codi_barri, seccio_censal""", db="Bartholdi").to_pandas()
    for r in sec.itertuples():
        bc = int(r.codi_barri); s = int(r.seccio_censal)
        rows.append(dict(geo_key=f"section:{bc}|{s}", level="seccio_censal",
                         code=f"{bc}|{s}", name=f"{r.nb} sec {s}",
                         parent_geo_key=f"barri:{bc}", codi_districte=-1,
                         codi_barri=bc, lon=None, lat=None, computed_at=now))

    db = lancedb.connect(LAKE)
    tbls = db.list_tables(); tbls = getattr(tbls, "tables", tbls)
    tbl = db.open_table(DST) if DST in tbls else db.create_table(DST, schema=SCHEMA)
    (tbl.merge_insert("geo_key").when_matched_update_all()
        .when_not_matched_insert_all().execute(rows))
    print(f"{DST}: {tbl.count_rows()} nodes")
    print(sql("SELECT level, count(*) n FROM re_dim_geography GROUP BY 1 "
              "ORDER BY min(length(parent_geo_key))", db="Bartholdi").to_pandas().to_string(index=False))


if __name__ == "__main__":
    main()
