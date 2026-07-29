#!/usr/bin/env python3
"""Barri boundaries as WGS84 GeoJSON, for the map layer in the BRI app.

The city publishes barri geometry as WKT in ETRS89 / UTM zone 31N (EPSG:25831), which
Leaflet cannot read: web maps want lon/lat degrees (EPSG:4326). This reprojects once and
writes a static file rather than converting 73 polygons on every request.

Ring winding is left as published. Coordinates are rounded to 6 decimals, about 11 cm,
which is far finer than a barri boundary needs and roughly halves the file.
"""
from __future__ import annotations

import json
import pathlib
import re
import sys

from pyproj import Transformer

SRC = pathlib.Path("/mnt/projects/dev/barcelona-re/data/barris_raw.json")
DST = pathlib.Path(sys.argv[1] if len(sys.argv) > 1
                   else "/home/deathstar/reversing/bri/webapp/static/geo/barris.geojson")
TF = Transformer.from_crs("EPSG:25831", "EPSG:4326", always_xy=True)


def rings(wkt: str):
    """WKT POLYGON / MULTIPOLYGON to a list of rings of (x, y). Good enough for these
    two shapes; anything else is reported rather than silently dropped."""
    kind = wkt.strip().split("(", 1)[0].strip().upper()
    if kind not in ("POLYGON", "MULTIPOLYGON"):
        raise ValueError(f"unsupported geometry: {kind}")
    out = []
    for chunk in re.findall(r"\(([^()]*)\)", wkt):
        pts = []
        for pair in chunk.split(","):
            bits = pair.split()
            if len(bits) >= 2:
                pts.append((float(bits[0]), float(bits[1])))
        if len(pts) >= 4:
            out.append(pts)
    return out


def main() -> int:
    rows = json.loads(SRC.read_text())
    features = []
    for r in rows:
        wkt = r.get("geometria_etrs89") or r.get("geometria_wgs84")
        if not wkt:
            print(f"  no geometry for {r.get('nom_barri')}")
            continue
        coords = []
        for ring in rings(wkt):
            xs, ys = zip(*ring)
            lon, lat = TF.transform(xs, ys)
            coords.append([[round(a, 6), round(b, 6)] for a, b in zip(lon, lat)])
        features.append(dict(
            type="Feature",
            geometry=dict(type="Polygon", coordinates=coords),
            properties=dict(
                codi_barri=int(r["codi_barri"]), nom_barri=r["nom_barri"],
                codi_districte=int(r["codi_districte"]), nom_districte=r["nom_districte"])))

    DST.parent.mkdir(parents=True, exist_ok=True)
    DST.write_text(json.dumps(dict(type="FeatureCollection", features=features),
                              separators=(",", ":")))
    lons = [c[0] for f in features for ring in f["geometry"]["coordinates"] for c in ring]
    lats = [c[1] for f in features for ring in f["geometry"]["coordinates"] for c in ring]
    print(f"  {len(features)} barris -> {DST} ({DST.stat().st_size/1024:.0f} KB)")
    print(f"  bounds lon {min(lons):.4f}..{max(lons):.4f}  lat {min(lats):.4f}..{max(lats):.4f}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
