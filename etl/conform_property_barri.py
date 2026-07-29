#!/usr/bin/env python3
"""Fit stage 1: put a barri foreign key on the property spine.

Everything downstream joins on barri, so this is the first fit. Four tiers,
best first, each recording its own method and confidence rather than pretending
one number fits all:

  1. point_in_polygon   trusted coordinates (geo_precision street / street_number)
                        assigned exactly against the 73 polygons.
  2. street_gazetteer   a street -> dominant-barri table built by point-in-
                        polygoning the 735,686 occupancy-certificate coordinates
                        and grouping by street name, then joined on the listing's
                        street text. This is how listings with only a street name
                        (no trusted coordinate) still land in the right barri.
  3. text_normalize     the raw portal barri text, de-articled and case-folded,
                        matched to the 73 official names.
  4. postcode           dominant barri from re_postcode_barri. Coarse, flagged
                        low, used only when nothing better exists.

District-centroid coordinates are NEVER point-in-polygoned: geo_precision
'district' means the coordinate is a district centroid, so it would assign the
whole district to one barri with false confidence.

Writes a NEW table re_property_barri (property_key -> barri + method +
confidence), additive. listings_fact is left untouched.
"""
from __future__ import annotations

import datetime as dt
import pathlib
import re
import sys
import unicodedata

import lancedb
import numpy as np
import pyarrow as pa

sys.path.insert(0, str(pathlib.Path(__file__).parent))
import bcn_geo                                               # noqa: E402
sys.path.insert(0, "/mnt/projects/Deathstar-Lakehouse")
from lakehouse import sql                                    # noqa: E402

LAKE = pathlib.Path("/mnt/projects/Deathstar-Lakehouse/lance/Bartholdi")
DST = "re_property_barri"

SCHEMA = pa.schema([
    ("property_key", pa.string()),
    ("codi_barri", pa.int32()),
    ("nom_barri", pa.string()),
    ("nom_districte", pa.string()),
    ("barri_method", pa.string()),
    ("barri_confidence", pa.float64()),
    ("computed_at", pa.string()),
])

CONF = {"point_in_polygon": 1.0, "street_gazetteer": 0.85,
        "text_normalize": 0.7, "postcode": 0.4, "none": 0.0}


def norm_street(s: str) -> str:
    if not s:
        return ""
    s = unicodedata.normalize("NFKD", s.lower()).encode("ascii", "ignore").decode()
    s = re.sub(r"^(carrer de la |carrer del |carrer de l'|carrer de |carrer d'|carrer |"
               r"avinguda del |avinguda de la |avinguda de |avinguda |avda |av |"
               r"passeig de la |passeig del |passeig de |passeig |placa de la |"
               r"placa del |placa de |placa |via |ronda de |ronda |c/ |c\\. )", "", s)
    return re.sub(r"[^a-z0-9 ]", "", s).strip()


# Vernacular names the portals use that are substrings of no official name.
BARRI_ALIAS = {
    "galvany": "sant gervasi galvany",
    "el farro": "putxet i el farro", "farro": "putxet i el farro",
    "gracia nova": "camp den grassot i gracia nova",
    "sec": "poble sec", "poble sec": "poble sec",
    "el clot": "clot", "navas": "navas",
    "turo parc": "sant gervasi galvany", "turo park": "sant gervasi galvany",
    "putxet": "putxet i el farro", "tres torres": "tres torres",
}


def _debrand(s: str) -> str:
    """Strip portal title prefixes and collapse the doubled-text parser artifact."""
    s = re.sub(r"^(piso|casa|atic|dúplex|duplex|estudi|estudio|local|apartament|"
               r"apartamento|planta|loft) (en|a) ", "", s.strip(), flags=re.I)
    s = re.sub(r"^en ", "", s, flags=re.I)
    # "X X" doubled -> "X"
    half = len(s) // 2
    if s[:half].strip().lower() == s[half:].strip().lower() and half > 3:
        s = s[:half].strip()
    return s


def norm_barri(s: str) -> str:
    if not s:
        return ""
    s = _debrand(s)
    s = unicodedata.normalize("NFKD", s.lower()).encode("ascii", "ignore").decode()
    s = re.sub(r"[^a-z0-9 ]", " ", s)
    s = re.sub(r"^(el |la |els |les |l |de |del )+", "", s)
    return re.sub(r"\s+", " ", s).strip()


def main() -> None:
    db = lancedb.connect(LAKE)
    barris = bcn_geo.load_barris()
    meta = {b["code"]: b for b in barris}
    print(f"{len(barris)} polygons")

    lf = sql("""SELECT property_key, barri, street, postcode, lat, lon, geo_precision
                FROM listings_fact""", db="Bartholdi").to_pandas()
    n = len(lf)
    code = np.full(n, -1, dtype=np.int32)
    method = np.array(["none"] * n, dtype=object)

    # tier 1 --------------------------------------------------------------
    trust = (lf.geo_precision.isin(["street", "street_number"])
             & lf.lat.between(41.2, 41.6) & lf.lon.between(1.9, 2.4)).to_numpy()
    idx = np.where(trust)[0]
    if idx.size:
        got = bcn_geo.assign(barris, lf.lon.to_numpy()[idx], lf.lat.to_numpy()[idx])
        hit = got >= 0
        code[idx[hit]] = got[hit]; method[idx[hit]] = "point_in_polygon"
    print(f"  tier1 point_in_polygon : {(method=='point_in_polygon').sum():>5}")

    # gazetteer: street -> dominant barri, from certificate coordinates ----
    cert = sql("""SELECT nomvia, latitud lat, longitud lon
                  FROM bcn_real_estate_certificate_occupancy
                  WHERE latitud BETWEEN 41.2 AND 41.6 AND nomvia IS NOT NULL""",
               db="Bartholdi").to_pandas()
    cert_code = bcn_geo.assign(barris, cert.lon.to_numpy(), cert.lat.to_numpy())
    cert = cert.assign(code=cert_code)
    cert = cert[cert.code >= 0]
    cert["key"] = cert.nomvia.map(norm_street)
    gaz = (cert[cert.key != ""].groupby("key").code
           .agg(lambda s: s.value_counts().idxmax()).to_dict())
    print(f"  gazetteer streets      : {len(gaz):>5}")

    # tier 2 --------------------------------------------------------------
    todo = np.where(code < 0)[0]
    for i in todo:
        k = norm_street(lf.street.iloc[i])
        if k and k in gaz:
            code[i] = gaz[k]; method[i] = "street_gazetteer"
    print(f"  tier2 street_gazetteer : {(method=='street_gazetteer').sum():>5}")

    # tier 3: normalise the free-text barri against the 73 ----------------
    # exact -> contains (either direction) -> vernacular alias. Contains catches
    # "la ribera" inside "sant pere santa caterina i la ribera" etc.
    off = {norm_barri(b["name"]): b["code"] for b in barris}
    off_items = list(off.items())

    def match_barri(k: str) -> int:
        if not k:
            return -1
        if k in off:
            return off[k]
        if k in BARRI_ALIAS and BARRI_ALIAS[k] in off:
            return off[BARRI_ALIAS[k]]
        cands = [c for name, c in off_items
                 if len(k) >= 4 and (k in name or name in k)]
        if len(set(cands)) == 1:            # unambiguous containment only
            return cands[0]
        if k in BARRI_ALIAS:                 # alias whose target is itself vernacular
            a = BARRI_ALIAS[k]
            for name, c in off_items:
                if a in name or name in a:
                    return c
        return -1

    todo = np.where(code < 0)[0]
    for i in todo:
        c = match_barri(norm_barri(lf.barri.iloc[i]))
        if c >= 0:
            code[i] = c; method[i] = "text_normalize"
    print(f"  tier3 text_normalize   : {(method=='text_normalize').sum():>5}")

    # tier 4: postcode -> dominant barri ----------------------------------
    xwalk = sql("""SELECT postcode, codi_barri FROM re_postcode_barri
                   WHERE is_dominant AND postcode LIKE '08%'""",
                db="Bartholdi").to_pandas()
    dom = {str(r.postcode): int(r.codi_barri) for r in xwalk.itertuples()}
    todo = np.where(code < 0)[0]
    for i in todo:
        pc = str(lf.postcode.iloc[i]).strip()[:5]
        if pc in dom:
            code[i] = dom[pc]; method[i] = "postcode"
    print(f"  tier4 postcode         : {(method=='postcode').sum():>5}")

    now = dt.datetime.now().astimezone().isoformat(timespec="seconds")
    rows = []
    for i in range(n):
        c = int(code[i])
        b = meta.get(c)
        rows.append(dict(
            property_key=lf.property_key.iloc[i],
            codi_barri=c if b else -1,
            nom_barri=b["name"] if b else "",
            nom_districte=b["dist"] if b else "",
            barri_method=str(method[i]),
            barri_confidence=CONF[str(method[i])],
            computed_at=now))

    # property_key is not unique in listings_fact; keep the best assignment per key
    best = {}
    for r in rows:
        k = r["property_key"]
        if k not in best or r["barri_confidence"] > best[k]["barri_confidence"]:
            best[k] = r
    dropped = len(rows) - len(best)
    if dropped:
        print(f"  collapsed {dropped} duplicate property_key rows")
    rows = list(best.values())

    names = db.list_tables(); names = getattr(names, "tables", names)
    tbl = db.open_table(DST) if DST in names else db.create_table(DST, schema=SCHEMA)
    (tbl.merge_insert("property_key").when_matched_update_all()
        .when_not_matched_insert_all().execute(rows))

    assigned = (code >= 0).sum()
    print(f"\n{DST}: {tbl.count_rows()} rows | assigned {assigned}/{n} "
          f"({assigned/n:.1%}) | unresolved {(code<0).sum()}")


if __name__ == "__main__":
    main()
