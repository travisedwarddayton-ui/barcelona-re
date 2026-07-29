#!/usr/bin/env python3
"""Coverage measurement: the thing that makes "are we done" decidable.

Until now the pipeline had no completion test. It crawled until the pages ran
out and called that the inventory, which is how fotocasa quietly returned 7,315
unique adverts against its own declared 14,678 without anything noticing.

This asks each source, per partition, how many listings IT says exist, counts
what actually landed in `listing_observation`, and writes the pair to
`listing_crawl_coverage`. That turns the crawl into a closed loop: re-crawl only
the partitions below threshold, and stop when the table says stop.

Same discipline that verified the certificate registers at 100 percent: ask the
source for its count, count what was stored, compare.

    python etl/coverage.py                 measure from cache, write the table
    python etl/coverage.py --gaps          print the partitions still short
    python etl/coverage.py --refresh       re-fetch page 1 of each partition
"""
from __future__ import annotations

import argparse
import datetime as dt
import pathlib
import re
import sys

import lancedb
import pyarrow as pa

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
from agents.contract import Contract, available          # noqa: E402
from agents.extract import extract_cards                 # noqa: E402
from agents.fetch import Fetcher, SourceBlocked          # noqa: E402

LAKE = pathlib.Path("/mnt/projects/Deathstar-Lakehouse/lance/Bartholdi")
TABLE = "listing_crawl_coverage"
THRESHOLD = 0.95

SCHEMA = pa.schema([
    ("coverage_key",     pa.string()),   # source|transaction|partition
    ("source_id",        pa.string()),
    ("transaction_type", pa.string()),
    ("partition",        pa.string()),
    ("declared_total",   pa.int64()),    # what the SOURCE says exists, -1 if it won't say
    ("captured_ads",     pa.int64()),    # distinct source_listing_id we hold
    ("pct_captured",     pa.float64()),
    ("complete",         pa.bool_()),
    ("page_1_cards",     pa.int32()),
    ("note",             pa.string()),
    ("measured_at",      pa.string()),
])

# How each source states its own result count. Discovered by reading the pages,
# not guessed: fotocasa puts it in the hydration payload, the other two render it.
DECLARED = {
    "fotocasa":   [r'"realEstates":(\d+)'],
    "habitaclia": [r'([\d.]+)\s*(?:viviendas|inmuebles|resultados)',
                   r'"totalResults"\s*:\s*(\d+)'],
    "pisos":      [r'([\d.]+)\s*(?:viviendas|inmuebles|resultados|anuncios)',
                   r'"total"\s*:\s*(\d+)'],
}


def declared_from(html: str, source_id: str) -> int:
    for pat in DECLARED.get(source_id, []):
        m = re.search(pat, html, re.I)
        if m:
            try:
                return int(m.group(1).replace(".", "").replace(",", ""))
            except ValueError:
                continue
    return -1


def captured_counts(con) -> dict:
    """Distinct adverts we hold, keyed by (source, transaction, partition).

    Partition is inferred from the URL because the observation row does not
    carry it. Rows crawled before partitioning existed land under '' and are
    counted against the whole-city partition.
    """
    rows = con.sql("""
        SELECT source_id, transaction_type, url, count(DISTINCT source_listing_id) AS n
        FROM o GROUP BY 1,2,3
    """).fetchall()
    out = {}
    for src, tt, url, n in rows:
        out[(src, tt)] = out.get((src, tt), 0) + n
    return out


def measure(refresh: bool) -> list[dict]:
    import duckdb
    db = lancedb.connect(LAKE)
    t = db.open_table("listing_observation")
    con = duckdb.connect()
    con.register("o", t.to_lance().to_table(
        columns=["source_id", "transaction_type", "source_listing_id", "url",
                 "crawl_partition"]))

    now = dt.datetime.now().astimezone().isoformat(timespec="seconds")
    out = []
    for sid in available():
        c = Contract.load(sid)
        f = Fetcher(sid, min_delay=c.min_delay, proxy=c.proxy)
        parts = c.partitions or [""]
        for tt, base in c.list_urls.items():
            for part in parts:
                url = base.format(partition=part) if part else base
                note, declared, ncards = "", -1, 0
                try:
                    html = f.get(url, force=refresh)
                    declared = declared_from(html, sid)
                    ncards = len(extract_cards(html, c))
                except SourceBlocked as e:
                    note = f"blocked: {e}"
                except Exception as e:
                    note = f"{type(e).__name__}: {str(e)[:80]}"

                # Attribute by the recorded partition, never by the URL: fotocasa
                # detail URLs carry a feature slug (ascensor-no-amueblado) and no
                # geography at all, so URL matching silently reported 1.5 percent
                # coverage on a source that was actually at 50.
                cap = con.sql("""
                    SELECT count(DISTINCT source_listing_id) FROM o
                    WHERE source_id = ? AND transaction_type = ? AND crawl_partition = ?
                """, params=[sid, tt, part]).fetchone()[0]

                pct = (cap / declared) if declared > 0 else (1.0 if cap and declared == -1 else 0.0)
                out.append({
                    "coverage_key": f"{sid}|{tt}|{part}",
                    "source_id": sid, "transaction_type": tt, "partition": part,
                    "declared_total": declared, "captured_ads": cap,
                    "pct_captured": round(min(pct, 1.0), 4),
                    "complete": bool(declared > 0 and pct >= THRESHOLD),
                    "page_1_cards": ncards,
                    "note": note or ("source declares no total" if declared < 0 else ""),
                    "measured_at": now,
                })
    return out


def con_city(sid: str, tt: str) -> int:
    """Distinct adverts held for a source and transaction, ignoring partitions."""
    import duckdb
    db = lancedb.connect(LAKE)
    t = db.open_table("listing_observation")
    c = duckdb.connect()
    c.register("o", t.to_lance().to_table(
        columns=["source_id", "transaction_type", "source_listing_id"]))
    return c.sql("""SELECT count(DISTINCT source_listing_id) FROM o
                    WHERE source_id = ? AND transaction_type = ?""",
                 params=[sid, tt]).fetchone()[0]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--gaps", action="store_true")
    ap.add_argument("--refresh", action="store_true")
    a = ap.parse_args()

    rows = measure(a.refresh)
    db = lancedb.connect(LAKE)
    data = pa.Table.from_pylist(rows, schema=SCHEMA)
    names = getattr(db.list_tables(), "tables", db.list_tables())
    if TABLE not in names:
        tbl = db.create_table(TABLE, data=data)
    else:
        tbl = db.open_table(TABLE)
        (tbl.merge_insert("coverage_key").when_matched_update_all()
            .when_not_matched_insert_all().execute(data))
        tbl.optimize()

    # City-level truth. Partitions OVERLAP (a district contains its barris), so
    # summing per-partition declared totals double counts: fotocasa's districts
    # declare 12,551 and its barris 8,753 against a real city total of 14,678.
    # Overlap is harmless for crawling because emit is idempotent, but it is
    # fatal as a denominator, so completeness is judged city-wide.
    by_src = {}
    for sid in {r["source_id"] for r in rows}:
        for tt in {r["transaction_type"] for r in rows if r["source_id"] == sid}:
            city = max((r["declared_total"] for r in rows
                        if r["source_id"] == sid and r["transaction_type"] == tt), default=-1)
            cap = con_city(sid, tt)
            s = by_src.setdefault(sid, {"decl": 0, "cap": 0, "n": 0, "done": 0})
            s["decl"] += max(city, 0)
            s["cap"] += cap
    for r in rows:
        s = by_src.setdefault(r["source_id"], {"decl": 0, "cap": 0, "n": 0, "done": 0})
        s["n"] += 1
        s["done"] += int(r["complete"])

    print(f"{TABLE}: {tbl.count_rows():,} rows\n")
    print(f"  {'source':<12}{'partitions':>11}{'complete':>10}{'city total':>12}{'captured':>10}{'pct':>8}")
    for src, s in sorted(by_src.items()):
        pct = (s["cap"] / s["decl"] * 100) if s["decl"] else 0
        print(f"  {src:<12}{s['n']:>11}{s['done']:>10}{s['decl']:>11,}{s['cap']:>10,}{pct:>7.1f}%")

    if a.gaps:
        gaps = [r for r in rows if not r["complete"] and r["declared_total"] > 0]
        gaps.sort(key=lambda r: r["declared_total"] - r["captured_ads"], reverse=True)
        print(f"\n  {len(gaps)} partitions below {THRESHOLD:.0%}, biggest shortfalls first:")
        for r in gaps[:25]:
            print(f"    {r['source_id']:<11}{r['transaction_type']:<11}"
                  f"{r['partition'][:34]:<36}{r['captured_ads']:>6}/{r['declared_total']:<7}"
                  f"{r['pct_captured']:>7.1%}  {r['note'][:40]}")


if __name__ == "__main__":
    main()
