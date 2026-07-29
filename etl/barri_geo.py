#!/usr/bin/env python3
"""Exact barri assignment from coordinates, by point in polygon.

Why this exists: assigning a listing's barri from its postcode is a guess.
Barcelona postcodes do not nest inside barris, 145 of 291 span more than one, so
the best a postcode can give is a dominant share. But fotocasa publishes
`coordinates.latitude/longitude` on every listing, and the Ajuntament publishes
the 73 barri polygons, so for those rows the answer is not a guess at all.

Ray casting in pure Python rather than shapely: the dependency is ~90MB with
scipy in tow, /mnt/projects sits at 89 percent, and even-odd ray casting is
twenty lines. Bounding boxes prefilter so the per-point cost is one or two real
polygon tests instead of 73.

WKT is parsed directly. The source ships POLYGON and MULTIPOLYGON in the same
column, and only exterior rings matter here: Barcelona barris have no holes, and
treating a hole as solid would misassign a point rather than fail loudly, so if
that assumption ever breaks it breaks quietly. Recorded here deliberately.
"""
from __future__ import annotations

import json
import pathlib
import re

BARRIS = pathlib.Path(__file__).resolve().parent.parent / "data" / "barris_raw.json"
_RING = re.compile(r"\(([^()]+)\)")


def _rings(wkt: str) -> list[list[tuple[float, float]]]:
    out = []
    for body in _RING.findall(wkt or ""):
        pts = []
        for pair in body.split(","):
            parts = pair.split()
            if len(parts) >= 2:
                try:
                    pts.append((float(parts[0]), float(parts[1])))   # lon, lat
                except ValueError:
                    continue
        if len(pts) >= 4:
            out.append(pts)
    return out


def _point_in_ring(lon: float, lat: float, ring) -> bool:
    """Even-odd ray casting. Boundary points may fall either way; immaterial at
    the scale of a barri boundary versus a listing's published precision."""
    inside = False
    n = len(ring)
    j = n - 1
    for i in range(n):
        xi, yi = ring[i]
        xj, yj = ring[j]
        if (yi > lat) != (yj > lat):
            x_at = (xj - xi) * (lat - yi) / (yj - yi) + xi
            if lon < x_at:
                inside = not inside
        j = i
    return inside


class BarriIndex:
    """73 barri polygons with bounding-box prefilter."""

    def __init__(self, path: pathlib.Path = BARRIS):
        self.entries = []
        for rec in json.loads(path.read_text()):
            rings = _rings(rec.get("geometria_wgs84", ""))
            if not rings:
                continue
            pts = [p for r in rings for p in r]
            self.entries.append({
                "codi_barri": int(rec["codi_barri"]),
                "nom_barri": rec["nom_barri"],
                "codi_districte": int(rec["codi_districte"]),
                "nom_districte": rec["nom_districte"],
                "rings": rings,
                "bbox": (min(p[0] for p in pts), min(p[1] for p in pts),
                         max(p[0] for p in pts), max(p[1] for p in pts)),
            })

    def __len__(self) -> int:
        return len(self.entries)

    def lookup(self, lat, lon):
        """Return the barri containing this point, or None. Never guesses."""
        if lat is None or lon is None:
            return None
        for e in self.entries:
            x0, y0, x1, y1 = e["bbox"]
            if not (x0 <= lon <= x1 and y0 <= lat <= y1):
                continue
            if any(_point_in_ring(lon, lat, r) for r in e["rings"]):
                return e
        return None


if __name__ == "__main__":
    import lancedb
    import duckdb

    idx = BarriIndex()
    print(f"  loaded {len(idx)} barri polygons")

    db = lancedb.connect("/mnt/projects/Deathstar-Lakehouse/lance/Bartholdi")
    t = db.open_table("listing_observation")
    con = duckdb.connect()
    con.register("o", t.to_lance().to_table(
        columns=["lat", "lon", "barri_raw", "source_domain", "source_listing_id"]))
    rows = con.sql("""SELECT DISTINCT source_listing_id, lat, lon, barri_raw
                      FROM o WHERE lat IS NOT NULL LIMIT 4000""").fetchall()

    hit = miss = agree = 0
    import unicodedata

    def norm(s):
        s = "".join(c for c in unicodedata.normalize("NFKD", str(s or ""))
                    if not unicodedata.combining(c)).lower()
        return re.sub(r"[^a-z0-9]", "", s)

    for _id, lat, lon, raw in rows:
        e = idx.lookup(lat, lon)
        if e:
            hit += 1
            if raw and norm(raw) == norm(e["nom_barri"]):
                agree += 1
        else:
            miss += 1
    print(f"  {len(rows)} geolocated listings tested")
    print(f"    resolved to a barri polygon : {hit:,} ({hit/max(len(rows),1):.1%})")
    print(f"    outside every polygon       : {miss:,}")
    print(f"    polygon agrees with the portal's own barri label: {agree:,}"
          f" ({agree/max(hit,1):.1%} of resolved)")
