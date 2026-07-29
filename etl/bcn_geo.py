#!/usr/bin/env python3
"""Shared point-in-polygon helper for the Barcelona barri geometry.

One owner for the WKT parsing and ray-casting, so re_postcode_barri.py and the
property/certificate conformance both assign points the same way. No shapely on
this box, so ray casting is vectorised over numpy per polygon.
"""
from __future__ import annotations

import json
import pathlib
import re

import numpy as np

GEO = pathlib.Path(__file__).parent.parent / "data" / "barris_raw.json"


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


def _inside(ring: np.ndarray, x: np.ndarray, y: np.ndarray) -> np.ndarray:
    """Even-odd ray casting, vectorised across all points at once."""
    x1, y1 = ring[:-1, 0], ring[:-1, 1]
    x2, y2 = ring[1:, 0], ring[1:, 1]
    hit = np.zeros(x.shape, dtype=bool)
    for i in range(len(x1)):
        cond = (y1[i] > y) != (y2[i] > y)
        if not cond.any():
            continue
        xint = (x2[i] - x1[i]) * (y - y1[i]) / (y2[i] - y1[i] + 1e-15) + x1[i]
        hit ^= cond & (x < xint)
    return hit


def load_barris() -> list[dict]:
    """73 barris, each with rings and a bbox, plus code/name/district."""
    out = []
    for g in json.loads(GEO.read_text()):
        rings = parse_wkt(g["geometria_wgs84"])
        if not rings:
            continue
        allp = np.vstack(rings)
        out.append(dict(
            code=int(g["codi_barri"]), name=g["nom_barri"], dist=g["nom_districte"],
            rings=rings,
            bbox=(allp[:, 0].min(), allp[:, 0].max(), allp[:, 1].min(), allp[:, 1].max())))
    return out


def assign(barris: list[dict], lon: np.ndarray, lat: np.ndarray) -> np.ndarray:
    """Return codi_barri per point, -1 for points outside every barri."""
    x = np.asarray(lon, float); y = np.asarray(lat, float)
    out = np.full(x.shape, -1, dtype=np.int32)
    for b in barris:
        lo_x, hi_x, lo_y, hi_y = b["bbox"]
        cand = np.where((out < 0) & (x >= lo_x) & (x <= hi_x)
                        & (y >= lo_y) & (y <= hi_y))[0]
        if cand.size == 0:
            continue
        inside_any = np.zeros(cand.size, dtype=bool)
        for ring in b["rings"]:
            inside_any ^= _inside(ring, x[cand], y[cand])
        out[cand[inside_any]] = b["code"]
    return out
