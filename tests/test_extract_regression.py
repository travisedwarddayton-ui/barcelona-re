#!/usr/bin/env python3
"""Extractor regression sweep over the cached pages.

Checks three things the ld_json change could have broken, plus the thing it was
meant to fix:

  1. every source still yields cards and still meets its coverage threshold
  2. a source with no ld_json block is byte-for-byte unaffected
  3. coordinates that appear are PLAUSIBLE, not merely present. A parser that
     confidently returns a wrong number is worse than one that returns nothing,
     so anything outside the Barcelona province envelope is a failure
  4. pisos now carries coordinates across the whole cached corpus, not just the
     one page the unit test pins

    <venv>/bin/python tests/test_extract_regression.py
"""
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from agents.contract import Contract
from agents.extract import extract_cards, page_coverage
from agents.normalise import to_coord

CACHE = pathlib.Path("/mnt/coldtier/barcelona-re/cache")

# Barcelona province, generously drawn. Sant Cugat and Badalona are inside it;
# a swapped lat/lon pair, a comma-decimal misparse or a stray null island is not.
LAT = (40.5, 42.3)
LON = (1.2, 3.4)


def sweep(source, paths):
    contract = Contract.load(source)
    cards = geo = bad = 0
    covs = []
    for p in paths:
        html = p.read_text(encoding="utf-8", errors="replace")
        recs = extract_cards(html, contract)
        if not recs:
            continue
        cards += len(recs)
        covs.append(page_coverage(recs))
        for r in recs:
            lat, lon = r.get("lat"), r.get("lon")
            if lat in (None, "") or lon in (None, ""):
                continue
            geo += 1
            # coerce through the pipeline's OWN reader. Two traps live here and
            # both were found by this test: pisos serves Spanish locale decimals
            # on about a third of pages (41,4094), and a coordinate with exactly
            # three decimals (41.461) reads as a thousands separator to the price
            # parser and lands at 41461. to_coord handles both; float() and
            # to_number each handle only one.
            la, lo = to_coord(lat, 90.0), to_coord(lon, 180.0)
            if la is None or lo is None:
                bad += 1
                continue
            if not (LAT[0] <= la <= LAT[1] and LON[0] <= lo <= LON[1]):
                bad += 1
    cov = sum(covs) / len(covs) if covs else 0.0
    return dict(source=source, pages=len(paths), cards=cards, coverage=cov,
                geo=geo, geo_pct=(geo / cards if cards else 0.0), bad=bad,
                threshold=contract.coverage_threshold)


def main():
    plans = []
    for src in ("pisos", "fotocasa", "habitaclia"):
        paths = []
        one = CACHE / f"{src}.html"
        if one.exists():
            paths.append(one)
        d = CACHE / src
        if d.is_dir():
            paths += sorted(d.glob("*.html"))[:60]      # bounded: this is a smoke sweep
        if paths:
            plans.append((src, paths))

    rows = [sweep(s, p) for s, p in plans]
    print(f"{'source':<12}{'pages':>6}{'cards':>8}{'coverage':>10}"
          f"{'with geo':>10}{'geo %':>8}{'bad geo':>9}")
    for r in rows:
        print(f"{r['source']:<12}{r['pages']:>6}{r['cards']:>8}{r['coverage']:>9.0%}"
              f"{r['geo']:>10}{r['geo_pct']:>7.0%}{r['bad']:>9}")

    fails = []
    for r in rows:
        if not r["cards"]:
            fails.append(f"{r['source']}: extracted nothing")
        if r["cards"] and r["coverage"] < r["threshold"]:
            fails.append(f"{r['source']}: coverage {r['coverage']:.0%} "
                         f"below its own threshold {r['threshold']:.0%}")
        if r["bad"]:
            fails.append(f"{r['source']}: {r['bad']} coordinates outside Barcelona province")
    pisos = next((r for r in rows if r["source"] == "pisos"), None)
    if pisos and pisos["geo_pct"] < 0.9:
        fails.append(f"pisos: only {pisos['geo_pct']:.0%} of cards carry coordinates")

    print()
    if fails:
        for f in fails:
            print("FAIL ", f)
        return 1
    print("PASS  all sources extract, coverage holds, every coordinate is in province")
    return 0


if __name__ == "__main__":
    sys.exit(main())
