#!/usr/bin/env python3
"""Fit stage 3: the intent layer, the differentiator.

A cèdula d'habitabilitat and an energy certificate are both legally required
BEFORE a property can be sold or let, and both are pulled ahead of listing. So
each is a dated, address-level, forward-looking signal of transaction intent,
free, from the public record. Casafari does not read this (confirmed from its
decompiled model): it uses cadastre for valuation, never as an intent signal.

This is a NARROW fact at event grain: one row per certificate, carrying only the
analytical columns (barri, year, type, cadastral ref). It does not duplicate the
35/72 source columns, which stay in the two bcn_real_estate_certificate_* tables.
Barri comes from point-in-polygon on the certificate coordinate, the same
assignment used everywhere else.

Writes re_fact_intent_event (event grain) and prints the barri-year rate that
rolls up into the signal.
"""
from __future__ import annotations

import datetime as dt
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
DST = "re_fact_intent_event"

SCHEMA = pa.schema([
    ("event_key", pa.string()),
    ("cert_type", pa.string()),          # cedula | energy
    ("codi_barri", pa.int32()),
    ("nom_barri", pa.string()),
    ("year", pa.int32()),
    ("cadastral_ref", pa.string()),
    ("lon", pa.float64()),
    ("lat", pa.float64()),
    ("computed_at", pa.string()),
])


def load(cert_type: str, q: str, barris, meta) -> list[dict]:
    df = sql(q, db="Bartholdi").to_pandas()
    df = df[df.lat.between(41.2, 41.6) & df.lon.between(1.9, 2.4)]
    code = bcn_geo.assign(barris, df.lon.to_numpy(), df.lat.to_numpy())
    now = dt.datetime.now().astimezone().isoformat(timespec="seconds")
    rows = []
    for r, c in zip(df.itertuples(), code):
        b = meta.get(int(c))
        yr = None
        try:
            yr = int(str(r.yr)[:4])
        except (TypeError, ValueError):
            pass
        rows.append(dict(
            event_key=f"{cert_type}:{r.eid}", cert_type=cert_type,
            codi_barri=int(c) if b else -1, nom_barri=b["name"] if b else "",
            year=yr, cadastral_ref=str(r.rc)[:20] if r.rc else "",
            lon=float(r.lon), lat=float(r.lat), computed_at=now))
    return rows


def main() -> None:
    db = lancedb.connect(LAKE)
    barris = bcn_geo.load_barris()
    meta = {b["code"]: b for b in barris}

    rows = []
    rows += load("cedula", """
        SELECT id_cedula eid, referencia_cadastral rc,
               CAST(data_resolucio AS VARCHAR) yr, longitud lon, latitud lat
        FROM bcn_real_estate_certificate_occupancy
        WHERE latitud IS NOT NULL AND longitud IS NOT NULL""", barris, meta)
    print(f"  cedula events:  {len(rows):>7}")
    n0 = len(rows)
    rows += load("energy", """
        SELECT num_cas eid, referencia_cadastral rc,
               CAST(data_entrada AS VARCHAR) yr, longitud lon, latitud lat
        FROM bcn_real_estate_energy_certificate
        WHERE latitud IS NOT NULL AND longitud IS NOT NULL""", barris, meta)
    print(f"  energy events:  {len(rows)-n0:>7}")

    inb = sum(1 for r in rows if r["codi_barri"] > 0)
    print(f"  assigned to a barri: {inb}/{len(rows)} ({inb/len(rows):.1%})")

    tbls = db.list_tables(); tbls = getattr(tbls, "tables", tbls)
    tbl = db.open_table(DST) if DST in tbls else db.create_table(DST, schema=SCHEMA)
    for i in range(0, len(rows), 50000):
        (tbl.merge_insert("event_key").when_matched_update_all()
            .when_not_matched_insert_all().execute(rows[i:i + 50000]))
    print(f"\n{DST}: {tbl.count_rows()} rows")

    print("\nintent rate = cedula events per barri, recent full years:")
    print(sql("""SELECT nom_barri, year, count(*) cedulas
                 FROM re_fact_intent_event
                 WHERE cert_type='cedula' AND codi_barri>0 AND year BETWEEN 2023 AND 2025
                 GROUP BY nom_barri, year
                 ORDER BY cedulas DESC LIMIT 8""", db="Bartholdi").to_pandas().to_string(index=False))


if __name__ == "__main__":
    main()
