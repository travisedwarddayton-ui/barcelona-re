#!/usr/bin/env python3
"""Fill the pisos.com coordinate gap in listing_observation from cached HTML.

Why this exists: the pisos contract never read the schema.org JSON-LD blocks that
carry GeoCoordinates, so 25,288 pisos observations landed with no lat/lon. The
contract is fixed now, but stored rows predate it and a crawl would only fix rows
it happens to re-see. The raw pages are already on disk, so this closes the gap
without touching the network.

Safety, in the order it is enforced:

  1. ONLY fills rows where lat IS NULL. An existing coordinate is never
     overwritten, so this cannot disagree with what a source already said.
  2. Every candidate is validated against the Barcelona province envelope
     BEFORE anything is written. Out-of-envelope values are dropped, not stored.
  3. The payload is the FULL existing row with two columns changed, and the
     script proves that column-by-column against the original before writing,
     because merge_insert().when_matched_update_all() replaces whole rows.
  4. Dry run is the default. --apply is required to write.
  5. Writes are merge_insert on observation_id: additive, idempotent, no delete.
     listing_observation is the evidence layer and cannot be regenerated, which
     is exactly why it is only ever migrated additively.

listings_fact is NOT touched here. It is fully derived, so after this runs, the
correct next step is to re-run etl/build_listings_fact.py and let it re-derive.

    python etl/backfill_pisos_coords.py              # dry run
    python etl/backfill_pisos_coords.py --apply
"""
import argparse
import pathlib
import sys
from urllib.parse import urlsplit

import lancedb
import pyarrow as pa

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from agents.contract import Contract
from agents.extract import extract_cards
from agents.normalise import to_coord

LAKE = "/mnt/projects/Deathstar-Lakehouse/lance/Bartholdi"
TABLE = "listing_observation"
KEY = "observation_id"
CACHE = pathlib.Path("/mnt/coldtier/barcelona-re/cache/pisos")

# Barcelona province, generously drawn. Anything outside is not a coordinate we
# are willing to assert, so it is dropped rather than stored.
LAT = (40.5, 42.3)
LON = (1.2, 3.4)


def url_path(u) -> str:
    return urlsplit(str(u or "")).path.rstrip("/")


def cache_index() -> dict:
    """url-path -> (lat, lon) for every cached pisos card with a valid pair."""
    contract = Contract.load("pisos")
    out, rejected = {}, 0
    pages = sorted(CACHE.glob("*.html"))
    for p in pages:
        html = p.read_text(encoding="utf-8", errors="replace")
        for r in extract_cards(html, contract):
            la = to_coord(r.get("lat"), 90.0)
            lo = to_coord(r.get("lon"), 180.0)
            u = url_path(r.get("url"))
            if not u or la is None or lo is None:
                continue
            if not (LAT[0] <= la <= LAT[1] and LON[0] <= lo <= LON[1]):
                rejected += 1
                continue
            out[u] = (la, lo)
    return out, len(pages), rejected


def main(apply: bool) -> int:
    geo, n_pages, rejected = cache_index()
    print(f"cache: {n_pages} pages -> {len(geo):,} listing URLs with a valid pair "
          f"({rejected} rejected by the envelope)")

    db = lancedb.connect(LAKE)
    tbl = db.open_table(TABLE)
    schema = tbl.schema
    df = tbl.to_pandas()
    before_rows = len(df)
    before_geo = int(df.lat.notna().sum())

    is_pisos = df.source_id.astype(str).str.contains("pisos", case=False, na=False)
    missing = df.lat.isna()
    paths = df.url.map(url_path)
    hit = paths.map(lambda p: p in geo)

    target = is_pisos & missing & hit
    print(f"{TABLE}: {before_rows:,} rows, {before_geo:,} already have coordinates")
    print(f"  pisos rows            : {int(is_pisos.sum()):,}")
    print(f"  ...missing coordinates: {int((is_pisos & missing).sum()):,}")
    print(f"  ...fillable from cache: {int(target.sum()):,}")

    if not target.any():
        print("nothing to do")
        return 0

    patch = df[target].copy()
    original = df[target].copy()
    coords = patch.url.map(url_path).map(geo.get)
    patch["lat"] = [c[0] for c in coords]
    patch["lon"] = [c[1] for c in coords]

    # ---- prove only lat/lon moved, because update_all replaces whole rows ----
    drifted = []
    for col in original.columns:
        if col in ("lat", "lon"):
            continue
        a, b = original[col], patch[col]
        same = (a.isna() & b.isna()) | (a.astype(str) == b.astype(str))
        if not bool(same.all()):
            drifted.append(f"{col} ({int((~same).sum())} rows)")
    if drifted:
        print("ABORT: payload differs from source outside lat/lon: " + ", ".join(drifted))
        return 1
    print(f"  payload verified      : {len(patch.columns)} columns, only lat/lon differ")

    # ---- the values themselves ----
    assert patch.lat.between(*LAT).all() and patch.lon.between(*LON).all(), \
        "a coordinate escaped the envelope after assembly"
    assert original.lat.isna().all(), "would overwrite an existing coordinate"
    print(f"  lat range             : {patch.lat.min():.4f} .. {patch.lat.max():.4f}")
    print(f"  lon range             : {patch.lon.min():.4f} .. {patch.lon.max():.4f}")

    if not apply:
        print(f"\nDRY RUN. {len(patch):,} rows would gain coordinates. "
              f"Re-run with --apply to write.")
        return 0

    data = pa.Table.from_pandas(patch, schema=schema, preserve_index=False)
    (tbl.merge_insert(KEY)
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .execute(data))
    tbl.optimize()

    after = db.open_table(TABLE).to_pandas()
    after_rows, after_geo = len(after), int(after.lat.notna().sum())
    oob = int((after.lat.notna() & ~after.lat.between(*LAT)).sum() +
              (after.lon.notna() & ~after.lon.between(*LON)).sum())
    print(f"\nrows      {before_rows:,} -> {after_rows:,}   (must not change)")
    print(f"with geo  {before_geo:,} -> {after_geo:,}   (+{after_geo - before_geo:,})")
    print(f"out of envelope after: {oob}")
    ok = (after_rows == before_rows and
          after_geo == before_geo + len(patch) and oob == 0)
    print("OK" if ok else "POST-CHECK FAILED")
    if ok:
        print("\nNext: re-run etl/build_listings_fact.py to re-derive listings_fact.")
    return 0 if ok else 1


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true", help="write; default is a dry run")
    sys.exit(main(ap.parse_args().apply))
