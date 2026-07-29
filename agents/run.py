#!/usr/bin/env python3
"""CLI for the listing agents.

    python -m agents.run --source habitaclia --pages 2
    python -m agents.run --source fotocasa --pages 3 --images
    python -m agents.run --all --pages 1 --dry-run

--dry-run exercises plan, fetch, extract and normalise but never writes, which
is how a new contract gets validated before it is allowed near the warehouse.
"""
from __future__ import annotations

import argparse
import json
import sys
import time

from .contract import Contract, available
from .extract import extract_cards, page_coverage
from .fetch import Fetcher, SourceBlocked
from .graph import Agent
from .normalise import normalise
from .schema import EXPECTED


def dry_run(source_id: str, transaction: str, pages: int) -> int:
    c = Contract.load(source_id)
    f = Fetcher(source_id, min_delay=c.min_delay, proxy=c.proxy)
    if c.proxy:
        print(f"  egress via {c.proxy}: {f.egress()}")
    print(f"\n=== {source_id} DRY RUN (nothing is written) ===")
    total = 0
    for page in range(1, pages + 1):
        base = c.list_urls.get(transaction)
        if not base:
            print(f"  no list url for '{transaction}'")
            return 0
        if c.partitions:
            base = base.format(partition=c.partitions[0])   # sample the first partition
        url = base if page == 1 else c.page_template.format(
            url=base, page=page, url_stem=base.rsplit(".", 1)[0])
        try:
            html = f.get(url)
        except SourceBlocked as e:
            print(f"  BLOCKED: {e}")
            return total
        except RuntimeError as e:
            print(f"  fetch failed: {e}")
            return total
        cards = extract_cards(html, c)
        cov = page_coverage(cards)
        print(f"  page {page}: {len(cards)} cards, coverage {cov:.0%}  {url}")
        if cards:
            miss = [fl for fl in EXPECTED
                    if sum(1 for x in cards if x.get(fl) not in (None, "", [])) == 0]
            if miss:
                print(f"    fields yielding nothing on every card: {miss}")
            row = normalise(cards[0], source_id, "dry", "dry", c.version)
            keep = ("source_listing_id", "price", "built_m2", "rooms", "baths",
                    "property_type", "transaction_type", "street", "street_number",
                    "barri_raw", "block_key", "geo_precision")
            print("    sample:", json.dumps({k: row[k] for k in keep},
                                            ensure_ascii=False))
            print(f"    images found: {len(cards[0].get('image_urls') or [])}")
        total += len(cards)
    print(f"  cache: {f.stats}")
    return total


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--source", choices=available())
    ap.add_argument("--all", action="store_true")
    ap.add_argument("--transaction", default="sale")
    ap.add_argument("--pages", type=int, default=2)
    ap.add_argument("--images", action="store_true")
    ap.add_argument("--max-images", type=int, default=6)
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args()

    targets = available() if a.all else ([a.source] if a.source else [])
    if not targets:
        ap.error("pass --source <id> or --all. Available: " + ", ".join(available()))

    rc = 0
    for sid in targets:
        t0 = time.time()
        if a.dry_run:
            n = dry_run(sid, a.transaction, a.pages)
            rc |= 0 if n else 1
            continue
        agent = Agent(sid)
        print(f"\n=== {sid} ===")
        state = agent.run(a.transaction, a.pages, a.images, a.max_images)
        for line in state.get("log", []):
            print(" ", line)
        print(f"  emitted {state.get('emitted', 0)} rows in {time.time()-t0:.0f}s"
              f"  cache={agent.fetcher.stats}")
        if state.get("blocked"):
            rc |= 2
    sys.exit(rc)


if __name__ == "__main__":
    main()
