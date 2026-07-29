#!/usr/bin/env python3
"""Assign cedules d'habitabilitat to barris, and write the listing-lead table.

An agent wins listings by reaching an owner before the portals do. The cedula register
names those owners' geography without naming the owners: a cedula is legally required to
sell or let, it expires, and an expired one is a hard block on transacting. So per barri:

  in_process  applications being processed right now, preparing to transact
  expiring    grants that lapse within 12 months, owners who must renew to sell
  expired     already lapsed, a latent pool that cannot transact until renewed

The register publishes lat/lon but not a barri, so this does the point-in-polygon against
the same city boundaries the map draws, with a bounding-box prefilter because 361k points
against 73 rings is otherwise pointlessly slow. 324 rows carry coordinates outside
Catalonia entirely and are dropped rather than snapped to the nearest barri.
"""
from __future__ import annotations

import json
import pathlib
import sys

import lancedb
import numpy as np
import pandas as pd
import pyarrow as pa

LH = "/mnt/projects/Deathstar-Lakehouse/lance/Bartholdi"
GEO = pathlib.Path("/home/deathstar/reversing/bri/webapp/static/geo/barris.geojson")
DST = "re_cedula_barri"
LAT, LON = (41.30, 41.48), (2.03, 2.25)          # the city, generously bounded


def rings():
    g = json.loads(GEO.read_text())
    out = []
    for f in g["features"]:
        for ring in f["geometry"]["coordinates"]:
            a = np.asarray(ring, dtype=float)
            out.append((f["properties"]["codi_barri"], f["properties"]["nom_barri"],
                        a, a[:, 0].min(), a[:, 0].max(), a[:, 1].min(), a[:, 1].max()))
    return out


def inside(ring, lon, lat):
    """Ray casting, vectorised over points for one ring."""
    x, y = ring[:, 0], ring[:, 1]
    x1, y1 = np.roll(x, -1), np.roll(y, -1)
    hit = np.zeros(len(lon), dtype=bool)
    for i in range(len(x)):
        a, b, c, d = x[i], y[i], x1[i], y1[i]
        cond = ((b > lat) != (d > lat))
        if not cond.any():
            continue
        with np.errstate(divide="ignore", invalid="ignore"):
            xint = (c - a) * (lat - b) / (d - b) + a
        hit ^= cond & (lon < xint)
    return hit


def main() -> int:
    c = lancedb.connect(LH).open_table("bcn_real_estate_certificate_occupancy") \
        .to_lance().to_table(columns=["municipi", "estat_cedula", "data_fi_vigencia",
                                      "data_solicitud", "latitud", "longitud",
                                      "superficie_util"]).to_pandas()
    c = c[(c.municipi == "Barcelona") & c.latitud.between(*LAT) & c.longitud.between(*LON)].copy()
    c["fi"] = pd.to_datetime(c.data_fi_vigencia.astype(str).str.slice(0, 10), errors="coerce")
    now = pd.Timestamp(sys.argv[1] if len(sys.argv) > 1 else pd.Timestamp.utcnow().date())
    c["bucket"] = np.where(
        c.estat_cedula == "En tramitació", "in_process",
        np.where((c.estat_cedula == "Atorgada") & c.fi.between(now, now + pd.Timedelta(days=365)),
                 "expiring",
                 np.where(c.estat_cedula == "Caducada", "expired", "other")))
    c = c[c.bucket != "other"]
    print(f"  {len(c):,} lead-bearing cedules: " + ", ".join(
        f"{k} {v:,}" for k, v in c.bucket.value_counts().items()))

    lon = c.longitud.to_numpy(float)
    lat = c.latitud.to_numpy(float)
    code = np.full(len(c), -1, dtype=np.int32)
    names = {}
    for cb, nb, ring, x0, x1, y0, y1 in rings():
        todo = (code < 0) & (lon >= x0) & (lon <= x1) & (lat >= y0) & (lat <= y1)
        if not todo.any():
            continue
        idx = np.flatnonzero(todo)
        hit = inside(ring, lon[idx], lat[idx])
        code[idx[hit]] = cb
        names[cb] = nb
    c["codi_barri"] = code
    placed = c[c.codi_barri >= 0]
    print(f"  placed in a barri: {len(placed):,} ({len(placed)/len(c):.1%}); "
          f"{len(c)-len(placed):,} fell outside every boundary")

    g = placed.groupby(["codi_barri", "bucket"]).size().unstack(fill_value=0)
    g = g.reindex(columns=["in_process", "expiring", "expired"], fill_value=0).reset_index()
    g["nom_barri"] = g.codi_barri.map(names)
    g["computed_at"] = pd.Timestamp.utcnow().isoformat()
    tbl = pa.Table.from_pandas(g[["codi_barri", "nom_barri", "in_process", "expiring",
                                  "expired", "computed_at"]], preserve_index=False)
    db = lancedb.connect(LH)
    try:
        db.open_table(DST)
        db.create_table(DST, tbl, mode="overwrite")
        action = "rebuilt"
    except Exception:
        db.create_table(DST, tbl)
        action = "created"
    print(f"  {action} {DST}: {len(g)} barris")
    print(g.sort_values("expiring", ascending=False).head(5).to_string(index=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
