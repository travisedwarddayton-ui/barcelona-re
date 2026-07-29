#!/usr/bin/env python3
"""pisos.com publishes coordinates and never gets asked for them.

Written as a failing test BEFORE the fix, against a cached page so it does not
touch the network and cannot silently pass because a live page changed.

The finding it locks in: 8,819 of 16,354 rows in listings_fact carry lat/lon,
and the split is by source, not by luck. fotocasa populates coordinates on
8,231 of 8,234 rows because its contract reads a JSON payload. pisos.com
populates 585 of 8,056 because its contract only reads card DOM, while every
page ships thirty <script type="application/ld+json"> blocks each holding a
GeoCoordinates pair.

    <venv>/bin/python tests/test_pisos_ldjson.py
"""
import json
import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from agents.contract import Contract
from agents.extract import extract_cards

CACHE = pathlib.Path("/mnt/coldtier/barcelona-re/cache/pisos.html")


def ld_blocks(html):
    out = []
    for raw in re.findall(
            r'<script[^>]*type=["\']application/ld\+json["\'][^>]*>(.*?)</script>',
            html, re.S):
        try:
            out.append(json.loads(raw))
        except json.JSONDecodeError:
            pass
    return out


def main():
    assert CACHE.exists(), f"no cached page at {CACHE}"
    html = CACHE.read_text(encoding="utf-8", errors="replace")

    # 1. the data is demonstrably in the page
    blocks = ld_blocks(html)
    with_geo = [b for b in blocks
                if isinstance(b, dict) and b.get("geo", {}).get("latitude")]
    print(f"ld+json blocks in page      : {len(blocks)}")
    print(f"  ...carrying GeoCoordinates: {len(with_geo)}")
    assert with_geo, "no coordinates in the page: the gap would be the SOURCE, not us"

    # 2. what the extractor currently returns
    contract = Contract.load("pisos")
    recs = extract_cards(html, contract)
    got = [r for r in recs if r.get("lat") not in (None, "")]
    print(f"cards extracted             : {len(recs)}")
    print(f"  ...with lat after extract : {len(got)}")

    covered = len(got) / len(recs) if recs else 0.0
    print(f"\ncoordinate coverage         : {covered:.0%}")

    if covered >= 0.9:
        print("PASS  coordinates are being read")
        return 0
    print(f"FAIL  {len(with_geo)} coordinate pairs are on the page and "
          f"{len(got)} reached the record")
    return 1


if __name__ == "__main__":
    sys.exit(main())
