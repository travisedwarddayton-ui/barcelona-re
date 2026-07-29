#!/usr/bin/env python3
"""Stage 3: load the raw corpus into the Bartholdi tenant.

Schema reality, from inspecting the actual files rather than assuming:

  * cadastre and renda publish at SECCIO CENSAL, roughly 1068 units, with
    Any / Codi_barri / Seccio_censal / <value>. That is the near-street grain,
    and it rolls up to barri cleanly.
  * some files are already long (Desc_valors + Valors), most are wide with a
    single named measure column. Both shapes are normalised to the same tidy
    triple so one table can hold every domain without inventing a schema per
    dataset.
  * HUT tourist licences are at ADDRESS level with lon/lat, finer than any
    other source here, so they get their own table rather than being flattened.

Tables written, all ADDITIVE, all keyed for merge_insert:
  re_facts     tidy long facts, every domain, every grain
  re_hut       tourist-use dwellings, one row per licence, with coordinates

Idempotent: natural composite keys, so a re-run converges instead of doubling.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import pathlib
import re

import lancedb
import pandas as pd
import pyarrow as pa

RAW = pathlib.Path("/mnt/coldtier/barcelona-re/raw")
LAKE = pathlib.Path("/mnt/projects/Deathstar-Lakehouse/lance/Bartholdi")

FACTS_SCHEMA = pa.schema([
    ("fact_key", pa.string()),
    ("domain", pa.string()),
    ("dataset", pa.string()),
    ("any", pa.int32()),
    ("codi_districte", pa.int32()),
    ("nom_districte", pa.string()),
    ("codi_barri", pa.int32()),
    ("nom_barri", pa.string()),
    ("seccio_censal", pa.int32()),      # -1 when the file is barri grain
    ("grain", pa.string()),             # "seccio_censal" | "barri"
    ("metric", pa.string()),
    ("value", pa.float64()),
    ("source_file", pa.string()),
    ("ingested_at", pa.string()),
])

HUT_SCHEMA = pa.schema([
    ("expedient", pa.string()),
    ("codi_districte", pa.int32()),
    ("nom_districte", pa.string()),
    ("codi_barri", pa.int32()),
    ("nom_barri", pa.string()),
    ("carrer", pa.string()),
    ("numero", pa.string()),
    ("pis", pa.string()),
    ("registre_generalitat", pa.string()),
    ("places", pa.float64()),
    ("lon", pa.float64()),
    ("lat", pa.float64()),
    ("ingested_at", pa.string()),
])


def norm(c: str) -> str:
    return re.sub(r"[^a-z0-9]", "", c.lower())


def find(cols, *cands):
    m = {norm(c): c for c in cols}
    for c in cands:
        if norm(c) in m:
            return m[norm(c)]
    return None


def load_tabular(path: pathlib.Path, domain: str) -> list[dict]:
    try:
        df = pd.read_csv(path, low_memory=False)
    except Exception:
        return []
    if df.empty:
        return []
    cols = list(df.columns)

    c_any = find(cols, "Any", "any")
    c_barri = find(cols, "Codi_Barri", "Codi_barri", "CODI_BARRI")
    if c_any is None or c_barri is None:
        return []                                   # not a barri-keyed fact table

    c_nbarri = find(cols, "Nom_Barri", "Nom_barri", "NOM_BARRI")
    c_dist = find(cols, "Codi_Districte", "Codi_districte", "CODI_DISTRICTE")
    c_ndist = find(cols, "Nom_Districte", "Nom_districte", "NOM_DISTRICTE")
    c_sec = find(cols, "Seccio_Censal", "Seccio_censal", "SECCIO_CENSAL")

    # long form: an explicit measure-name column plus a value column
    c_desc = find(cols, "Desc_valors", "Desc_Valors", "Descripcio")
    c_val = find(cols, "Valors", "Valor")

    keys = {c for c in (c_any, c_barri, c_nbarri, c_dist, c_ndist, c_sec, c_desc, c_val) if c}

    # Files like est-cadastre-edificacions-any-const carry an EXTRA categorical
    # dimension (construction-year band, premises-count band, migration
    # direction). Dropping it collapsed several genuinely different rows onto one
    # key. Summing them would have been wrong, so the dimension is folded into
    # the metric label instead and no information is lost.
    rest = [c for c in cols if c not in keys]
    dim_cols = [c for c in rest if not pd.api.types.is_numeric_dtype(df[c])]
    num_cols = [c for c in rest if pd.api.types.is_numeric_dtype(df[c])]

    if c_desc and c_val:
        pairs = [(c_desc, c_val)]
        dim_cols = []
    else:
        pairs = [(None, m) for m in (num_cols or rest[-1:])]

    dataset = path.parent.name
    now = dt.datetime.now().astimezone().isoformat(timespec="seconds")
    rows = []
    for desc_col, val_col in pairs:
        sub = df[[c for c in [c_any, c_dist, c_ndist, c_barri, c_nbarri, c_sec,
                              desc_col, val_col] + dim_cols if c]].copy()
        for r in sub.itertuples(index=False):
            d = dict(zip(sub.columns, r))
            try:
                year = int(d[c_any]); barri = int(d[c_barri])
            except (TypeError, ValueError):
                continue
            metric = str(d[desc_col]) if desc_col else val_col
            if dim_cols:
                metric += "|" + "|".join(f"{c}={d[c]}" for c in dim_cols)
            v = pd.to_numeric(d[val_col], errors="coerce")
            if pd.isna(v):
                continue
            sec = -1
            if c_sec:
                try:
                    sec = int(d[c_sec])
                except (TypeError, ValueError):
                    sec = -1
            key = hashlib.sha1(
                f"{dataset}|{year}|{barri}|{sec}|{metric}".encode()).hexdigest()[:24]
            rows.append(dict(
                fact_key=key, domain=domain, dataset=dataset, any=year,
                codi_districte=int(d[c_dist]) if c_dist and str(d[c_dist]).strip().isdigit() else -1,
                nom_districte=str(d[c_ndist]) if c_ndist else "",
                codi_barri=barri, nom_barri=str(d[c_nbarri]) if c_nbarri else "",
                seccio_censal=sec,
                grain="seccio_censal" if sec >= 0 else "barri",
                metric=metric[:120], value=float(v),
                source_file=path.name, ingested_at=now))
    return rows


def load_hut(path: pathlib.Path) -> list[dict]:
    df = pd.read_csv(path, low_memory=False)
    now = dt.datetime.now().astimezone().isoformat(timespec="seconds")
    out = []
    for r in df.itertuples(index=False):
        d = r._asdict()
        try:
            out.append(dict(
                expedient=str(d.get("N_EXPEDIENT", "")),
                codi_districte=int(d.get("CODI_DISTRICTE") or -1),
                nom_districte=str(d.get("NOM_DISTRICTE", "")),
                codi_barri=int(d.get("CODI_BARRI") or -1),
                nom_barri=str(d.get("NOM_BARRI", "")),
                carrer=str(d.get("CARRER", "")), numero=str(d.get("NUM1", "")),
                pis=str(d.get("PIS", "")),
                registre_generalitat=str(d.get("NUMERO_REGISTRE_GENERALITAT", "")),
                places=float(pd.to_numeric(d.get("NUMERO_PLACES"), errors="coerce") or 0),
                lon=float(pd.to_numeric(d.get("LONGITUD_X"), errors="coerce") or 0),
                lat=float(pd.to_numeric(d.get("LATITUD_Y"), errors="coerce") or 0),
                ingested_at=now))
        except (TypeError, ValueError):
            continue
    return out


def dedupe(rows: list[dict], key: str) -> list[dict]:
    """Collapse repeated keys, keeping the last seen, and SAY how many.

    Packages publish overlapping files: a per-year CSV and a full series file
    can both report the same (year, barri, section, metric). They should agree,
    so keeping one is correct. Silently collapsing them would not be, hence the
    count is printed rather than swallowed.
    """
    seen = {}
    for r in rows:
        seen[r[key]] = r
    dropped = len(rows) - len(seen)
    if dropped:
        print(f"  collapsed {dropped:,} repeated keys ({dropped/len(rows):.1%} of rows)")
    return list(seen.values())


def write(db, table: str, schema, rows, key: str) -> None:
    if not rows:
        return
    rows = dedupe(rows, key)
    names = db.list_tables()
    names = getattr(names, "tables", names)
    tbl = db.open_table(table) if table in names else db.create_table(table, schema=schema)
    for i in range(0, len(rows), 20000):
        (tbl.merge_insert(key).when_matched_update_all()
            .when_not_matched_insert_all().execute(rows[i:i + 20000]))
    print(f"  {table}: {tbl.count_rows()} rows")


def main() -> None:
    db = lancedb.connect(LAKE)
    facts, hut = [], []
    seen = 0
    for domain_dir in sorted(RAW.iterdir()):
        if not domain_dir.is_dir():
            continue
        domain = domain_dir.name
        n_before = len(facts)
        for path in sorted(domain_dir.rglob("*.csv")):
            seen += 1
            if domain == "turisme" and "hut" in path.name.lower():
                hut.extend(load_hut(path))
                continue
            facts.extend(load_tabular(path, domain))
        print(f"{domain:12} files parsed, facts +{len(facts)-n_before:,}")

    print(f"\n{seen} csv files read | {len(facts):,} facts | {len(hut):,} HUT licences\n")
    write(db, "re_facts", FACTS_SCHEMA, facts, "fact_key")
    write(db, "re_hut", HUT_SCHEMA, hut, "expedient")


if __name__ == "__main__":
    main()
