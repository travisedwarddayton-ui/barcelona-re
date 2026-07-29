#!/usr/bin/env python3
"""Barcelona pre-listing registers: occupancy certificates and energy certificates.

Two dedicated tables in the Bartholdi tenant, both address-level, both free,
both mechanically AHEAD of the portals:

  bcn_real_estate_certificate_occupancy   cedula d'habitabilitat
      Dades Obertes de Catalunya 3pqu-s3ga. A cedula is required to sell or let
      a dwelling. `estat_cedula` exposes the application lifecycle, so a unit
      sitting at "En tramitacio" is an owner preparing to transact.

  bcn_real_estate_energy_certificate      certificat d'eficiencia energetica
      Dades Obertes de Catalunya j6ii-t3w2. An EPC must be REGISTERED BEFORE a
      property can lawfully be advertised, and `motiu_de_la_certificacio`
      states whether the reason was Compravenda or Lloguer. That makes it the
      closest thing Barcelona has to a public "about to be listed" feed.

Filter, decided by measurement rather than assumption:
  cedules   municipi = 'Barcelona' and codi_ine = '08019' agree exactly, so the
            two tests select the identical 739,208 rows. No ambiguity.
  EPC       they DISAGREE. 294,073 rows match both, 117 carry the name
            Barcelona with another municipality's INE code, and 67 carry INE
            08019 under another name spelling. The union is taken so nothing is
            silently dropped, and `_municipi_match` records which test fired so
            a strict subset can still be selected downstream.

Schema is derived from the Socrata column metadata, not hand-listed, so every
source field is carried. Socrata system fields (leading ':', including the
:@computed_region_* geo enrichments) and the redundant `georefer_ncia` point
column are the only omissions; latitude and longitude are already present as
their own columns.

Completeness is asserted, not hoped for. Row count, distinct primary key count
and post-write table count must all equal the count the API reports for the
same predicate, and the live count is re-read afterwards to surface any drift.

Idempotent: merge_insert on the primary key, then optimize() so repeated runs
do not grow the Lance manifest.

    /mnt/projects/Deathstar-Lakehouse/.venv/bin/python etl/bcn_certificates.py
    ... --only cedules|energy
"""
from __future__ import annotations

import argparse
import datetime as dt
import pathlib
import sys
import time

import lancedb
import pyarrow as pa
import requests

LAKE = pathlib.Path("/mnt/projects/Deathstar-Lakehouse/lance/Bartholdi")
DUCK = pathlib.Path("/mnt/projects/Deathstar-Lakehouse/duckdb/Bartholdi.duckdb")
HOST = "https://analisi.transparenciacatalunya.cat"
PAGE = 50_000

DATASETS = {
    "cedules": dict(
        soda_id="3pqu-s3ga",
        table="bcn_real_estate_certificate_occupancy",
        pk="id_cedula",
        where="municipi = 'Barcelona' OR codi_ine = '08019'",
        strict_where="municipi = 'Barcelona' AND codi_ine = '08019'",
        label="cedula d'habitabilitat",
    ),
    "energy": dict(
        soda_id="j6ii-t3w2",
        table="bcn_real_estate_energy_certificate",
        pk="num_cas",
        where="poblacio = 'Barcelona' OR codi_poblacio = '08019'",
        strict_where="poblacio = 'Barcelona' AND codi_poblacio = '08019'",
        label="certificat d'eficiencia energetica",
    ),
}

# motiu_de_la_certificacio is a free-drifting picklist: Catalan and Spanish
# spellings, a typo ("Compraventa"), and mojibake. Normalised to a stable enum
# so the intent signal is queryable. Anything unmatched becomes "other", never
# guessed.
SALE = {"compravenda", "compraventa"}
RENT = {"lloguer", "alquiler"}

ARROW = {"number": pa.float64(), "money": pa.float64(),
         "calendar_date": pa.string(), "date": pa.string()}


def soda(path: str, params: dict, tries: int = 5):
    """GET with backoff. Socrata throttles unauthenticated callers."""
    last = None
    for attempt in range(tries):
        try:
            r = requests.get(f"{HOST}{path}", params=params, timeout=180)
            if r.status_code == 200:
                return r.json()
            last = f"HTTP {r.status_code}: {r.text[:200]}"
        except requests.RequestException as e:            # noqa: PERF203
            last = f"{type(e).__name__}: {e}"
        time.sleep(2 ** attempt)
    raise RuntimeError(f"SODA failed after {tries} tries: {last}")


def live_count(soda_id: str, where: str) -> int:
    return int(soda(f"/resource/{soda_id}.json",
                    {"$select": "count(*) as n", "$where": where})[0]["n"])


def columns(soda_id: str):
    """Source columns, straight from the dataset metadata."""
    meta = soda(f"/api/views/{soda_id}.json", {})
    cols, skipped = [], []
    for c in meta["columns"]:
        f, t = c["fieldName"], c["dataTypeName"]
        if f.startswith(":") or t == "point":
            skipped.append(f"{f} ({t})")
            continue
        cols.append((f, t))
    return cols, skipped, meta.get("rowsUpdatedAt")


def fetch_all(soda_id: str, where: str, pk: str, expected: int) -> list[dict]:
    """Page the whole predicate. Ordered by the unique pk so paging is stable."""
    rows, offset = [], 0
    while True:
        page = soda(f"/resource/{soda_id}.json",
                    {"$where": where, "$order": pk, "$limit": PAGE, "$offset": offset})
        rows.extend(page)
        got = len(page)
        print(f"    offset {offset:>7,} +{got:>6,}  total {len(rows):>7,}/{expected:,}",
              flush=True)
        if got < PAGE:
            break
        offset += PAGE
        if offset > expected + PAGE:                      # runaway guard
            raise RuntimeError(f"paged past expected {expected}")
    return rows


def build(kind: str, cfg: dict, db) -> dict:
    print(f"\n=== {cfg['table']}  ({cfg['label']}) ===")

    cols, skipped, updated_at = columns(cfg["soda_id"])
    stamp = dt.datetime.fromtimestamp(updated_at).isoformat() if updated_at else "?"
    print(f"  source {cfg['soda_id']}, {len(cols)} columns kept, "
          f"{len(skipped)} system columns dropped: {', '.join(skipped) or 'none'}")
    print(f"  source last refreshed {stamp}")

    expected = live_count(cfg["soda_id"], cfg["where"])
    strict = live_count(cfg["soda_id"], cfg["strict_where"])
    print(f"  API reports {expected:,} rows for the union predicate "
          f"({strict:,} match name AND INE code)")

    t0 = time.time()
    raw = fetch_all(cfg["soda_id"], cfg["where"], cfg["pk"], expected)
    print(f"  downloaded {len(raw):,} rows in {time.time()-t0:.0f}s")

    # ---- completeness gate 1: every row the API promised, each one distinct
    assert len(raw) == expected, f"row shortfall: got {len(raw)}, API said {expected}"
    pks = {r.get(cfg["pk"]) for r in raw}
    assert None not in pks, "null primary key in source"
    assert len(pks) == expected, f"pk collision: {len(pks)} distinct vs {expected} rows"

    num_fields = {f for f, t in cols if t in ("number", "money")}
    fields = [f for f, _ in cols]
    schema = pa.schema(
        [(f, ARROW.get(t, pa.string())) for f, t in cols]
        + [("_intent", pa.string()), ("_municipi_match", pa.string()),
           ("_ingested_at", pa.string()), ("_source_dataset", pa.string())]
    )

    now = dt.datetime.now().astimezone().isoformat(timespec="seconds")
    coerce_fail = 0
    recs = []
    for r in raw:
        rec = {}
        for f in fields:
            v = r.get(f)
            if f in num_fields and v is not None:
                try:
                    v = float(v)
                except (TypeError, ValueError):
                    coerce_fail += 1
                    v = None
            rec[f] = v

        motiu = (r.get("motiu_de_la_certificacio") or "").strip().lower()
        rec["_intent"] = "sale" if motiu in SALE else "rent" if motiu in RENT else \
                         ("other" if kind == "energy" else "")

        if kind == "energy":
            by_name = r.get("poblacio") == "Barcelona"
            by_code = r.get("codi_poblacio") == "08019"
        else:
            by_name = r.get("municipi") == "Barcelona"
            by_code = r.get("codi_ine") == "08019"
        rec["_municipi_match"] = ("code_and_name" if by_name and by_code
                                 else "name_only" if by_name else "code_only")

        rec["_ingested_at"] = now
        rec["_source_dataset"] = cfg["soda_id"]
        recs.append(rec)

    if coerce_fail:
        print(f"  !! {coerce_fail} numeric values would not parse and were "
              f"stored as null (reported, not hidden)")

    data = pa.Table.from_pylist(recs, schema=schema)

    names = db.list_tables()
    names = getattr(names, "tables", names)
    if cfg["table"] not in names:
        tbl = db.create_table(cfg["table"], data=data)     # one commit, one manifest
        action = "created"
    else:
        tbl = db.open_table(cfg["table"])
        for i in range(0, len(recs), PAGE):
            (tbl.merge_insert(cfg["pk"]).when_matched_update_all()
                .when_not_matched_insert_all()
                .execute(data.slice(i, PAGE)))
        tbl.optimize()                                     # keeps the manifest flat
        action = "upserted"

    # ---- completeness gate 2: the table holds exactly what was promised
    n = tbl.count_rows()
    assert n == expected, f"table holds {n}, expected {expected}"

    after = live_count(cfg["soda_id"], cfg["where"])
    drift = after - expected
    print(f"  {action}: {n:,} rows, {len(schema)} columns "
          f"({len(cols)} source + 4 derived)")
    print(f"  live count re-read after write: {after:,} "
          f"({'no drift' if not drift else f'DRIFT {drift:+,} during the run'})")

    return dict(table=cfg["table"], rows=n, expected=expected, after=after,
                strict=strict, columns=len(schema), source_columns=len(cols),
                dropped=skipped, refreshed=stamp, coerce_fail=coerce_fail)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--only", choices=sorted(DATASETS))
    a = ap.parse_args()

    db = lancedb.connect(LAKE)
    todo = {a.only: DATASETS[a.only]} if a.only else DATASETS
    results = [build(k, cfg, db) for k, cfg in todo.items()]

    import duckdb
    duckdb.connect(DUCK).close()

    print("\n=== verification summary ===")
    ok = True
    for r in results:
        good = r["rows"] == r["expected"] == r["after"]
        ok &= good
        print(f"  {r['table']}")
        print(f"    rows downloaded and stored : {r['rows']:,}")
        print(f"    rows the API says exist    : {r['expected']:,}")
        print(f"    live re-check after write  : {r['after']:,}")
        print(f"    columns                    : {r['columns']} "
              f"({r['source_columns']} source, 4 derived)")
        print(f"    source last refreshed      : {r['refreshed']}")
        print(f"    COMPLETE                   : {'YES, 100%' if good else 'NO'}")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
