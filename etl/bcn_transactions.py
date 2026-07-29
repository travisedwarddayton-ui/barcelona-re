#!/usr/bin/env python3
"""Ingest Barcelona notarial property transactions into the Deathstar lakehouse.

Source: Ajuntament de Barcelona Open Data, dataset `notaris_compravendes_trans_tip_us`
        (number of property transactions from notarial records), one CSV per year.
        https://opendata-ajuntament.barcelona.cat/data/dataset/6e4e0b32-3347-442b-94d6-3d734b928815

Why this dataset: it is published at BARRI grain, monthly, split by property type,
which is exactly what the client asked for ("per zip code per type of buildings")
and finer than postal code. Residencial and Oficina are his two asset classes.

Tenant: `Bartholdi`, the client tenant, with real-estate tables namespaced `re_`.
Sits alongside the relationship corpus (conversations, documents, whatsapp_live)
so one client is one tenant. ADDITIVE ONLY: never touches the existing tables.

Idempotent: merge_insert on a composite natural key, so re-running converges.
Nothing is dropped or overwritten.
"""
from __future__ import annotations

import datetime as dt
import io
import pathlib
import urllib.request

import lancedb
import pandas as pd
import pyarrow as pa

LAKE = pathlib.Path("/mnt/projects/Deathstar-Lakehouse/lance/Bartholdi")
TABLE = "re_transactions"
DATASET = "6e4e0b32-3347-442b-94d6-3d734b928815"
BASE = ("https://opendata-ajuntament.barcelona.cat/data/dataset/"
        f"{DATASET}/resource/{{res}}/download/{{year}}_notaris_compravendes_trans_tip_us.csv")

# Resource ids per year, read off the CKAN package_show response.
RESOURCES = {
    2026: "0d292f7d-0ad6-431d-8a54-6e9ad9d47ac3",
    2025: "4b8c5cf6-56aa-4a64-b87f-6159a1272206",
    2024: "8cef2abe-824f-48ea-8f2a-7cdb2689a6f8",
    2023: "af3ad569-4f1e-4409-afb1-a760975a3519",
    2022: "1e8e5128-94fe-4e9b-9a7e-edf5a28ff812",
    2021: "e27e7dd8-b2c9-47ed-a43e-291e247b46a9",
}

SCHEMA = pa.schema([
    ("row_key", pa.string()),          # any|mes|codi_barri|tipologia  -> the PK
    ("any", pa.int32()),
    ("mes", pa.int32()),
    ("ym", pa.int32()),
    ("codi_districte", pa.int32()),
    ("nom_districte", pa.string()),
    ("codi_barri", pa.int32()),
    ("nom_barri", pa.string()),
    ("tipologia_codi", pa.int32()),
    ("tipologia_desc", pa.string()),
    ("nombre", pa.float64()),          # null where the source publishes ".."
    ("suppressed", pa.bool_()),        # true when the source suppressed the count
    ("source", pa.string()),
    ("ingested_at", pa.string()),
])


def fetch(year: int, res: str) -> pd.DataFrame:
    url = BASE.format(res=res, year=year)
    with urllib.request.urlopen(url, timeout=90) as r:
        return pd.read_csv(io.BytesIO(r.read()))


def main() -> None:
    now = dt.datetime.now().astimezone().isoformat(timespec="seconds")
    frames = []
    for year, res in sorted(RESOURCES.items()):
        df = fetch(year, res)
        print(f"  {year}: {len(df)} rows")
        frames.append(df)
    df = pd.concat(frames, ignore_index=True)

    # ".." is the source's suppression marker for small counts, not a zero.
    # Keep it as null and flag it, so downstream never silently treats a
    # privacy suppression as an absence of activity.
    raw = df["Nombre"].astype(str).str.strip()
    df["nombre"] = pd.to_numeric(df["Nombre"], errors="coerce")
    df["suppressed"] = df["nombre"].isna() & raw.ne("")

    out = pd.DataFrame({
        "any": df["Any"].astype("int32"),
        "mes": df["Mes"].astype("int32"),
        "codi_districte": df["Codi_Districte"].astype("int32"),
        "nom_districte": df["Nom_Districte"].astype(str),
        "codi_barri": df["Codi_Barri"].astype("int32"),
        "nom_barri": df["Nom_Barri"].astype(str),
        "tipologia_codi": df["Tipologia_Us_Codi"].astype("int32"),
        "tipologia_desc": df["Tipologia_Us_Desc"].astype(str),
        "nombre": df["nombre"].astype("float64"),
        "suppressed": df["suppressed"].astype(bool),
    })
    out["ym"] = (out["any"] * 100 + out["mes"]).astype("int32")
    out["row_key"] = (out["any"].astype(str) + "|" + out["mes"].astype(str) + "|"
                      + out["codi_barri"].astype(str) + "|" + out["tipologia_codi"].astype(str))
    out["source"] = "opendata-ajuntament.barcelona.cat/notaris_compravendes_trans_tip_us"
    out["ingested_at"] = now

    LAKE.mkdir(parents=True, exist_ok=True)
    db = lancedb.connect(LAKE)
    names = db.list_tables()
    names = getattr(names, "tables", names)
    tbl = (db.open_table(TABLE) if TABLE in names
           else db.create_table(TABLE, schema=SCHEMA))
    (tbl.merge_insert("row_key")
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .execute(out.to_dict("records")))

    print(f"\n{TABLE}: {tbl.count_rows()} rows")
    print(f"  barris {out.nom_barri.nunique()} | districtes {out.nom_districte.nunique()}")
    print(f"  months {out.ym.min()} to {out.ym.max()}")
    print(f"  suppressed {out.suppressed.mean():.1%}")


if __name__ == "__main__":
    main()
