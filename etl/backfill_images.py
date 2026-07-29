#!/usr/bin/env python3
"""Backfill thumbnails for observations that captured image URLs but never the bytes.

The 19:19-19:53 bulk pass ran without --images, so 12,081 observations carry the
portal's image_urls and zero pixels. Those URLs point at static CDNs
(static.fotocasa.es, fotos.imghs.net, images.habimg.com), not the listing app, so
the photos are recoverable without re-crawling a single listing page.

Writes a SEPARATE table, listing_image, rather than updating listing_observation:
the crawler holds that table open for merge_insert while this runs, and mutating a
shared table mid-flight is exactly what killed the 20:21 run.

  grain        source_listing_id x image_idx  (unprefixed id, as the observation stores it)
  idempotent   an already-stored (listing, idx) pair is skipped, so a re-run only fills gaps
  ordered      highest asking price first, because that is what the sourcing page shows first
  polite       one connection, the Fetcher's own image budget, disk cache in front

Usage:  backfill_images.py [--limit N] [--per-listing K] [--source fotocasa.es]
"""
from __future__ import annotations

import argparse
import sys
import time
import uuid

import lance
import lancedb
import pyarrow as pa

sys.path.insert(0, "/mnt/projects/dev/barcelona-re")
from agents.fetch import Fetcher, SourceBlocked          # noqa: E402
from agents.images import THUMB_EDGE, JPEG_QUALITY, process  # noqa: E402

LH = "/mnt/projects/Deathstar-Lakehouse/lance/Bartholdi"
TABLE = "listing_image"

# Every column is nullable on purpose. A non-nullable column added to a table the
# crawler merge_inserts into is the documented way this pipeline breaks.
SCHEMA = pa.schema([
    ("source_listing_id", pa.string()),   # bare id, joins listing_observation
    ("source_domain", pa.string()),       # readable form of source_id, next to the id
    ("image_idx", pa.int32()),            # position in the portal's gallery, 0 = hero
    ("image_url", pa.string()),           # provenance: exactly what was fetched
    ("thumbnail", pa.large_binary()),     # JPEG, long edge THUMB_EDGE px, quality JPEG_QUALITY
    ("thumb_edge", pa.int32()),           # how the stored form was derived, not just the result
    ("jpeg_quality", pa.int32()),
    ("dhash", pa.string()),               # near-duplicate matching across portals
    ("sha256", pa.string()),              # exact-byte syndication matching
    ("bytes_original", pa.int32()),
    ("bytes_thumb", pa.int32()),
    ("fetched_at", pa.string()),
    ("backfill_run_id", pa.string()),
])

SOURCE_OF = {"fotocasa.es": "fotocasa", "pisos.com": "pisos", "habitaclia.com": "habitaclia"}


def bare(source_listing_id: str) -> str:
    return str(source_listing_id).split(":", 1)[-1]


def open_or_none(db):
    """table_names() is cached on the connection, so ask the table itself."""
    try:
        return db.open_table(TABLE)
    except Exception:
        return None


def existing_pairs(db) -> set:
    t = open_or_none(db)
    if t is None:
        return set()
    rows = t.to_lance().to_table(columns=["source_listing_id", "image_idx"]).to_pylist()
    return {(r["source_listing_id"], r["image_idx"]) for r in rows}


def work_queue(limit: int, per_listing: int, only_source: str = "") -> list[dict]:
    """Observations lacking pixels, ordered by the asking price of the property they belong to."""
    obs = lance.dataset(f"{LH}/listing_observation.lance").to_table(
        columns=["source_listing_id", "source_domain", "image_urls", "image_count"]).to_pylist()
    pending = {}
    for r in obs:
        urls = r["image_urls"] or []
        if r["image_count"] or not urls:
            continue
        if only_source and r["source_domain"] != only_source:
            continue
        pending.setdefault(str(r["source_listing_id"]), (r["source_domain"], list(urls)[:per_listing]))

    fact = lance.dataset(f"{LH}/listings_fact.lance").to_table(
        columns=["source_listing_ids", "current_price"]).to_pylist()
    fact.sort(key=lambda r: -(r["current_price"] or 0))

    queue, seen = [], set()
    for f in fact:                                    # priced order first: what the app surfaces
        for sid in (f["source_listing_ids"] or []):
            b = bare(sid)
            if b in pending and b not in seen:
                seen.add(b)
                dom, urls = pending[b]
                queue.append(dict(sid=b, domain=dom, urls=urls, price=f["current_price"]))
    for b, (dom, urls) in pending.items():            # then anything not yet in the fact snapshot
        if b not in seen:
            queue.append(dict(sid=b, domain=dom, urls=urls, price=0))
    return queue[:limit] if limit else queue


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=0, help="listings to process, 0 = all pending")
    ap.add_argument("--per-listing", type=int, default=3)
    ap.add_argument("--source", default="")
    ap.add_argument("--flush-every", type=int, default=200, help="listings per lance commit")
    args = ap.parse_args()

    db = lancedb.connect(LH)
    done = existing_pairs(db)
    queue = work_queue(args.limit, args.per_listing, args.source)
    run_id = uuid.uuid4().hex[:12]
    print(f"run {run_id}: {len(queue)} listings pending, {len(done)} images already stored", flush=True)

    fetchers, rows, wrote, failed = {}, [], 0, 0
    t0 = time.time()

    def flush():
        nonlocal rows, wrote
        if not rows:
            return
        tbl = pa.Table.from_pylist(rows, schema=SCHEMA)
        t = open_or_none(db)
        if t is None:
            db.create_table(TABLE, tbl)
        else:
            t.add(tbl)
        wrote += len(rows)
        rows = []

    for n, item in enumerate(queue, 1):
        src = SOURCE_OF.get(item["domain"], item["domain"])
        f = fetchers.get(src)
        if f is None:
            # images ride the CDN budget, not the listing-page budget
            f = fetchers[src] = Fetcher(src, img_min_delay=0.15)
        for idx, url in enumerate(item["urls"]):
            if (item["sid"], idx) in done:
                continue
            try:
                raw = f.get_bytes(url)
            except SourceBlocked as e:
                print(f"BLOCKED {src}: {e}", flush=True)
                flush()
                return 2
            except Exception:
                raw = None
            if not raw:
                failed += 1
                continue
            got = process(raw)
            if not got:
                failed += 1
                continue
            thumb, dh, sha = got
            rows.append(dict(
                source_listing_id=item["sid"], source_domain=item["domain"], image_idx=idx,
                image_url=url, thumbnail=thumb, thumb_edge=THUMB_EDGE, jpeg_quality=JPEG_QUALITY,
                dhash=dh, sha256=sha, bytes_original=len(raw), bytes_thumb=len(thumb),
                fetched_at=time.strftime("%Y-%m-%dT%H:%M:%S%z"), backfill_run_id=run_id))
        if n % args.flush_every == 0:
            flush()
            rate = n / max(time.time() - t0, 1e-6)
            print(f"  {n}/{len(queue)} listings, {wrote} images stored, {failed} failed, "
                  f"{rate:.1f} listings/s", flush=True)

    flush()
    print(f"DONE run {run_id}: {wrote} images stored, {failed} failed, "
          f"{time.time() - t0:.0f}s", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
