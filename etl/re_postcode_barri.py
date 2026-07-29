#!/usr/bin/env python3
"""Build the postcode to barri crosswalk by point-in-polygon.

Why this exists: listings carry a postcode and no usable street number, because
Spanish portals withhold the door number on purpose. So a listing can never be
resolved to a building. But 292,060 energy certificates carry BOTH a postcode
and good coordinates, which means the postcode-to-barri relationship can be
measured directly from data already in the lake rather than looked up.

Postcode to barri is MANY-TO-MANY. 08028 spans several barris. Assigning each
postcode to a single dominant barri would be lossy in exactly the dense central
postcodes that matter most, so this table carries weights and the consumer is
expected to allocate proportionally.

Point-in-polygon also does double duty as a filter: the energy certificate
dataset covers all of Catalonia (17 comarques, 466 postcodes), and anything
outside the 73 Barcelona barri polygons simply falls out.

No shapely on this box, so ray casting is vectorised over numpy per polygon.
"""
from __future__ import annotations

import datetime as dt
import json
import pathlib
import re
import sys

import lancedb
import numpy as np
import pyarrow as pa

sys.path.insert(0, "/mnt/projects/Deathstar-Lakehouse")
from lakehouse import sql                                    # noqa: E402

LAKE = pathlib.Path("/mnt/projects/Deathstar-Lakehouse/lance/Bartholdi")
GEO = pathlib.Path(__file__).parent.parent / "data" / "barris_raw.json"
DST = "re_postcode_barri"

SCHEMA = pa.schema([
    ("xwalk_key", pa.string()),          # postcode|codi_barri
    ("postcode", pa.string()),
    ("codi_barri", pa.int32()),
    ("nom_barri", pa.string()),
    ("nom_districte", pa.string()),
    ("n_points", pa.int32()),            # certificates observed in this cell
    ("share_of_postcode", pa.float64()),  # allocate a postcode metric by THIS
    ("share_of_barri", pa.float64()),
    ("is_dominant", pa.bool_()),
    ("method", pa.string()),
    ("computed_at", pa.string()),
])


def parse_wkt(w: str) -> list[np.ndarray]:
    rings = []
    for chunk in re.findall(r"\(\(([^()]*)\)\)|\(([^()]+)\)", w):
        body = chunk[0] or chunk[1]
        pts = []
        for pair in body.split(","):
            p = pair.strip().split()
            if len(p) >= 2:
                try:
                    pts.append((float(p[0]), float(p[1])))
                except ValueError:
                    pass
        if len(pts) > 3:
            rings.append(np.asarray(pts))
    return rings


def inside(ring: np.ndarray, x: np.ndarray, y: np.ndarray) -> np.ndarray:
    """Even-odd ray casting, vectorised across all points at once."""
    x1, y1 = ring[:-1, 0], ring[:-1, 1]
    x2, y2 = ring[1:, 0], ring[1:, 1]
    hit = np.zeros(x.shape, dtype=bool)
    for i in range(len(x1)):
        cond = ((y1[i] > y) != (y2[i] > y))
        if not cond.any():
            continue
        xint = (x2[i] - x1[i]) * (y - y1[i]) / (y2[i] - y1[i] + 1e-15) + x1[i]
        hit ^= cond & (x < xint)
    return hit


def main() -> None:
    geo = json.loads(GEO.read_text())
    barris = []
    for g in geo:
        rings = parse_wkt(g["geometria_wgs84"])
        if not rings:
            continue
        allp = np.vstack(rings)
        barris.append(dict(
            code=int(g["codi_barri"]), name=g["nom_barri"],
            dist=g["nom_districte"], rings=rings,
            bbox=(allp[:, 0].min(), allp[:, 0].max(), allp[:, 1].min(), allp[:, 1].max())))
    print(f"{len(barris)} barri polygons loaded")

    df = sql("""SELECT CAST(codi_postal AS VARCHAR) pc, longitud lon, latitud lat
                FROM bcn_real_estate_energy_certificate
                WHERE latitud IS NOT NULL AND longitud IS NOT NULL
                  AND codi_postal IS NOT NULL""", db="Bartholdi").to_pandas()
    df = df[(df.lat.between(41.2, 41.6)) & (df.lon.between(1.9, 2.4))]
    x = df.lon.to_numpy(float); y = df.lat.to_numpy(float)
    pcs = df.pc.str.strip().str.slice(0, 5).to_numpy()
    print(f"{len(df):,} geolocated certificates to assign")

    assigned = np.full(len(df), -1, dtype=np.int32)
    for b in barris:
        lo_x, hi_x, lo_y, hi_y = b["bbox"]
        cand = np.where((assigned < 0) & (x >= lo_x) & (x <= hi_x)
                        & (y >= lo_y) & (y <= hi_y))[0]
        if cand.size == 0:
            continue
        inside_any = np.zeros(cand.size, dtype=bool)
        for ring in b["rings"]:
            inside_any ^= inside(ring, x[cand], y[cand])
        assigned[cand[inside_any]] = b["code"]

    hit = assigned >= 0
    print(f"assigned {hit.sum():,} ({hit.mean():.1%}); "
          f"{(~hit).sum():,} fell outside Barcelona city and were dropped")

    meta = {b["code"]: b for b in barris}
    from collections import Counter
    cell = Counter(zip(pcs[hit], assigned[hit]))
    per_pc = Counter(); per_barri = Counter()
    for (pc, code), n in cell.items():
        per_pc[pc] += n; per_barri[code] += n
    dominant = {}
    for (pc, code), n in cell.items():
        if n > dominant.get(pc, (0, None))[0]:
            dominant[pc] = (n, code)

    now = dt.datetime.now().astimezone().isoformat(timespec="seconds")
    rows = []
    for (pc, code), n in sorted(cell.items(), key=lambda kv: (-kv[1], kv[0][0])):
        b = meta[code]
        rows.append(dict(
            xwalk_key=f"{pc}|{code}", postcode=pc, codi_barri=int(code),
            nom_barri=b["name"], nom_districte=b["dist"], n_points=int(n),
            share_of_postcode=round(n / per_pc[pc], 5),
            share_of_barri=round(n / per_barri[code], 5),
            is_dominant=bool(dominant[pc][1] == code),
            method="point_in_polygon:energy_certificate", computed_at=now))

    db = lancedb.connect(LAKE)
    names = db.list_tables(); names = getattr(names, "tables", names)
    tbl = db.open_table(DST) if DST in names else db.create_table(DST, schema=SCHEMA)
    (tbl.merge_insert("xwalk_key").when_matched_update_all()
        .when_not_matched_insert_all().execute(rows))
    print(f"\n{DST}: {tbl.count_rows()} cells, {len(per_pc)} postcodes, "
          f"{len(per_barri)} barris")
    multi = sum(1 for pc in per_pc if sum(1 for (p, _) in cell if p == pc) > 1)
    print(f"postcodes spanning more than one barri: {multi} of {len(per_pc)} "
          f"-> weights matter, do not use dominant alone")


if __name__ == "__main__":
    main()
