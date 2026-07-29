#!/usr/bin/env python3
"""idealista Barcelona listings out of the Internet Archive, into the evidence layer.

WHY THIS ROUTE. idealista's live listing pages return 403 to this box (DataDome), and
`robots.txt` carries `Disallow: /*/pagina-*.htm`, which is the paginated surface a crawl
needs. So the live pages are not available to us, by the operator's own configuration.
The Wayback Machine is a different host serving its own archive, holds captures of those
pages going back to 2012, and defeats nothing to read. This reads archive.org and never
touches idealista.

WHAT IT IS AND IS NOT. Every row is a HISTORICAL sighting: an advert that existed on the
capture date, page one of a relevance-sorted result set. Thirty cards out of a market
carrying ~15,000 adverts, so it is a SAMPLE and never a census. Do not compute a median
from it and call it the market. What it is good for is that an advert seen in 2018 and an
advert seen today can resolve to the same physical unit, which is the only asking-price
history available to this project at any price.

PROVENANCE IS LOAD BEARING. Rows carry crawl_run_id = "archive:<capture timestamp>" and
observed_at = the capture time, so an archival sighting can never be mistaken for a live
crawl. `build_listings_fact.py` currently aggregates every observation it can see, so it
MUST learn to gate on that prefix before it is re-run, or eight-year-old adverts will be
counted into the current-market figures the app puts on screen. See docs/FINDING_archive_
provenance.md. This script deliberately writes the evidence layer only.

    python etl/idealista_archive.py                 # dry run, parses, writes nothing
    python etl/idealista_archive.py --write         # land it
    python etl/idealista_archive.py --limit 40 --write
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import pathlib
import re
import sys
import time
import urllib.parse
import urllib.request

import lance
import lancedb
import pyarrow as pa
from selectolax.parser import HTMLParser

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
from agents import normalise as N                                    # noqa: E402

LAKE = pathlib.Path("/mnt/projects/Deathstar-Lakehouse/lance/Bartholdi")
TABLE = "listing_observation"
SOURCE_ID = "idealista"
SOURCE_DOMAIN = "idealista.com"
CONTRACT_VERSION = 1
CITY = "Barcelona"

CDX = "https://web.archive.org/cdx/search/cdx"
WB = "https://web.archive.org/web/{ts}id_/{url}"
UA = ("Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) "
      "Chrome/126.0.0.0 Safari/537.36")

SURFACES = {
    "sale": "idealista.com/venta-viviendas/barcelona-barcelona*",
    "rent_long": "idealista.com/alquiler-viviendas/barcelona-barcelona*",
}

# archive.org returns 498 under load, which their own docs describe as rate limiting
# rather than an error. Back off and retry rather than dropping the capture: a skipped
# snapshot is a hole in a series that cannot be re-derived from anywhere else.
RETRY_STATUS = {429, 498, 503, 504}
BASE_SLEEP = 2.5

# The card carries the property type as the first word of its own title. Mapped to the
# vocabulary the other three contracts already emit so that one physical property does not
# split across two type labels at dedup time.
TYPE_MAP = {
    "piso": "flat", "pisos": "flat", "apartamento": "flat", "estudio": "studio",
    "atico": "penthouse", "duplex": "duplex", "casa": "house", "chalet": "house",
    "casa o chalet": "house", "finca": "house", "loft": "loft", "planta baja": "ground_floor",
    "local": "commercial", "oficina": "office", "garaje": "garage", "trastero": "trastero",
    "terreno": "land", "solar": "land",
}

PRICE = re.compile(r"([\d.]+)")
ROOMS = re.compile(r"^(\d+)\s*hab", re.I)
AREA = re.compile(r"^([\d.,]+)\s*m", re.I)
ADID = re.compile(r'data-adid="(\d+)"')


def fetch(url: str, tries: int = 4) -> str | None:
    for attempt in range(tries):
        req = urllib.request.Request(url, headers={"User-Agent": UA})
        try:
            with urllib.request.urlopen(req, timeout=45) as r:
                return r.read().decode("utf-8", "replace")
        except urllib.error.HTTPError as e:
            if e.code not in RETRY_STATUS or attempt == tries - 1:
                return None
            time.sleep(BASE_SLEEP * (2 ** attempt))
        except Exception:
            if attempt == tries - 1:
                return None
            time.sleep(BASE_SLEEP * (2 ** attempt))
    return None


def snapshots(surface_url: str, since: str = "2015",
              until: str = "9999") -> list[tuple[str, str]]:
    """(timestamp, original_url) for every 200 capture, NEWEST FIRST.

    Ordering and the floor are both load-bearing, learned from a run that spent 38
    minutes on 265 captures and produced nothing:

    * CDX returns oldest first. Captures before 2015 are a page shape this contract does
      not read, they are ~45% of the sale surface, and they yield zero cards. Reading
      them first meant three hours before the first usable row.
    * Newest first also means a run that is stopped early still leaves the most relevant
      years landed, rather than the least.
    """
    q = urllib.parse.urlencode({
        "url": surface_url, "output": "json",
        "fl": "timestamp,original,statuscode", "filter": "statuscode:200",
        "collapse": "digest", "limit": "20000"})
    body = fetch(f"{CDX}?{q}")
    if not body:
        return []
    rows = json.loads(body)[1:]
    keep = {(r[0], r[1]) for r in rows if since <= r[0][:4] <= until}
    return sorted(keep, reverse=True)


def cards(html: str) -> list[dict]:
    """One dict per advert card. Empty list means the capture is a JS shell, not a page."""
    out = []
    for art in HTMLParser(html).css("article.item"):
        raw = art.html or ""
        m = ADID.search(raw)
        link = art.css_first("a.item-link")
        if not m or link is None:
            continue
        details = [d.text(strip=True) for d in art.css("span.item-detail")]
        price_el = art.css_first("span.item-price")
        agent_el = art.css_first("picture.logo-branding a")
        desc_el = art.css_first("div.item-description")
        out.append({
            "adid": m.group(1),
            "href": link.attributes.get("href") or "",
            "title": (link.attributes.get("title") or link.text(strip=True) or "").strip(),
            "price_txt": price_el.text(strip=True) if price_el else "",
            "details": details,
            "agent": (agent_el.attributes.get("title") or "").strip() if agent_el else "",
            "description": desc_el.text(strip=True) if desc_el else "",
            "card_text": re.sub(r"\s+", " ", art.text(separator=" ", strip=True))[:2000],
        })
    return out


def property_type(title: str) -> str:
    head = N.strip_accents(title.split(" en ")[0]).lower().strip()
    for k in sorted(TYPE_MAP, key=len, reverse=True):
        if head.startswith(k):
            return TYPE_MAP[k]
    return "other"


def observation(card: dict, ts: str, transaction: str, observed_at: str) -> dict:
    """One card -> one listing_observation row, normalised by the shared helpers so the
    dedup key is byte-identical to what fotocasa, pisos and habitaclia produce."""
    title = card["title"]
    # The title is positional and always the same shape:
    #   "Ático en calle de Teodora Lamadrid, Sant Gervasi - La Bonanova, Barcelona"
    #    type       street                   barri                      city
    # so the segments are read by POSITION, not by pattern. Two things this avoids, both
    # observed on the first thirty cards parsed:
    #   parse_location() splits on the hyphen, and "Sant Gervasi - La Bonanova" is ONE
    #   barri, not a district and a barri. Splitting it invented a geography.
    #   parse_street() needs a way type, and idealista often omits it ("Dúplex en Abdó
    #   Terradas, ..."), which left street empty and pushed the STREET into the barri
    #   field. An empty street is not cosmetic: block_key is street|m2|floor, so it
    #   silently destroys the dedup this whole load exists to feed.
    after = title.split(" en ", 1)[1] if " en " in title else title
    segs = [s.strip() for s in after.split(",") if s.strip()]
    segs = [s for s in segs if N.strip_accents(s).lower() != "barcelona"]
    street_raw, street_no = N.parse_street(segs[0]) if segs else ("", "")
    if not street_raw and segs:
        street_raw = segs[0]                      # positional fallback: street comes first
    barri_raw = ", ".join(segs[1:])               # hyphenated barri names stay intact
    district_raw = ""                             # resolved from barri by the geo spine

    price = N.to_number(PRICE.search(card["price_txt"]).group(1)) if PRICE.search(card["price_txt"]) else None
    rooms = area = None
    floor_txt = ""
    lift = None
    for d in card["details"]:
        if (m := ROOMS.match(d)):
            rooms = int(m.group(1))
        elif (m := AREA.match(d)):
            area = N.to_number(m.group(1))
        elif "planta" in d.lower() or "bajo" in d.lower() or "entresuelo" in d.lower():
            floor_txt = d
            lift = ("con ascensor" in d.lower()) if "ascensor" in d.lower() else None

    floor = N.norm_floor(floor_txt)
    street_n = N.norm_street(street_raw)
    ppm2 = round(price / area, 2) if price and area else None

    # extract_coverage is the contract's own honesty check: which of the fields this
    # source is supposed to yield actually came out of THIS card.
    expect = (price, area, rooms, street_raw, title)
    coverage = round(sum(1 for v in expect if v not in (None, "")) / len(expect), 3)

    href = card["href"]
    url = href if href.startswith("http") else f"https://www.idealista.com{href}"
    return {
        "observation_id": N.observation_id(SOURCE_ID, card["adid"], observed_at),
        "source_id": SOURCE_ID,
        "source_listing_id": card["adid"],
        "url": url,
        "observed_at": observed_at,
        "crawl_run_id": f"archive:{ts}",
        "transaction_type": transaction,
        "property_type": property_type(title),
        "price": price,
        "price_unit": "total" if transaction == "sale" else "month",
        "currency": "EUR",
        "price_per_m2": ppm2,
        "built_m2": area,
        "rooms": rooms,
        "floor": floor,
        "has_lift": lift,
        "address_raw": after,
        "street": street_raw,
        "street_number": street_no,
        "district_raw": district_raw,
        "barri_raw": barri_raw,
        "geo_precision": "none",
        "agent_name": card["agent"],
        "agent_type": "agency" if card["agent"] else "unknown",
        "title": title[:300],
        "description": card["description"][:2000],
        "card_text": card["card_text"],
        "raw_attrs": json.dumps({"details": card["details"]}, ensure_ascii=False),
        "block_key": N.block_key(street_n, area, floor),
        "contract_version": CONTRACT_VERSION,
        "extract_coverage": coverage,
        "healed": False,
        "crawl_partition": f"archive/{ts[:6]}",
        "source_domain": SOURCE_DOMAIN,
        "city": CITY,
        "image_count": 0,
    }


def to_arrow(rows: list[dict]) -> pa.Table:
    """Build against the LIVE schema rather than a copy of it: the evidence layer is
    migrated additively, so a column added upstream must not silently drop here."""
    schema = lance.dataset(str(LAKE / f"{TABLE}.lance")).schema
    cols = {}
    for f in schema:
        vals = [r.get(f.name) for r in rows]
        if pa.types.is_list(f.type) or pa.types.is_large_list(f.type):
            vals = [v if v is not None else [] for v in vals]
        cols[f.name] = pa.array(vals, type=f.type)
    return pa.Table.from_pydict(cols, schema=schema)


def flush(rows: list[dict]) -> int:
    """Land a batch and compact. Called every FLUSH_EVERY captures, not once at the end.

    The first version accumulated everything in memory and wrote after both surfaces
    finished, which put a total-loss window across a multi-hour run. Batches are
    idempotent because observation_id is deterministic, so a restart re-fetches but never
    duplicates.

    optimize() on every flush is deliberate. Many small Lance commits grow the manifest
    quadratically, which has already cost this box 27GB once on a per-node writer.
    """
    if not rows:
        return 0
    uniq = {r["observation_id"]: r for r in rows}
    tbl = lancedb.connect(LAKE).open_table(TABLE)
    (tbl.merge_insert("observation_id").when_matched_update_all()
        .when_not_matched_insert_all().execute(to_arrow(list(uniq.values()))))
    tbl.optimize(cleanup_older_than=dt.timedelta(minutes=10))
    return len(uniq)


FLUSH_EVERY = 100          # captures, not rows


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=0, help="max captures per surface")
    ap.add_argument("--write", action="store_true", help="land it; default is a dry run")
    ap.add_argument("--sleep", type=float, default=BASE_SLEEP)
    ap.add_argument("--surfaces", default="", help="comma list of SURFACES keys; default all")
    ap.add_argument("--since", default="2015",
                    help="skip captures before this year; the contract cannot read them")
    ap.add_argument("--until", default="9999",
                    help="skip captures after this year. Resume window: a run that wedges "
                         "part way can be restarted over what it did not reach, instead of "
                         "refetching an hour of captures already landed.")
    a = ap.parse_args()

    all_rows, pending, landed = [], [], 0
    stats = {"captures": 0, "shells": 0, "failed": 0, "cards": 0}
    want = [x.strip() for x in a.surfaces.split(",") if x.strip()] or list(SURFACES)
    for transaction, surface in [(k, SURFACES[k]) for k in want]:
        snaps = snapshots(surface, since=a.since, until=a.until)
        if a.limit and len(snaps) > a.limit:
            # spread the sample across the whole capture range. Taking the first N would
            # take only 2012-2013, whose markup this contract does not read, and would
            # report a zero yield that says nothing about the years that do parse.
            step = len(snaps) / a.limit
            snaps = [snaps[int(i * step)] for i in range(a.limit)]
        print(f"\n{transaction}: {len(snaps):,} captures")
        for i, (ts, url) in enumerate(snaps, 1):
            html = fetch(WB.format(ts=ts, url=url))
            stats["captures"] += 1
            if html is None:
                stats["failed"] += 1
                print(f"  [{i:>4}/{len(snaps)}] {ts}  FETCH FAILED")
                time.sleep(a.sleep)
                continue
            cs = cards(html)
            if not cs:
                stats["shells"] += 1
            else:
                observed = (f"{ts[:4]}-{ts[4:6]}-{ts[6:8]}T{ts[8:10]}:{ts[10:12]}:"
                            f"{ts[12:14]}+00:00")
                got = [observation(c, ts, transaction, observed) for c in cs]
                all_rows.extend(got)
                pending.extend(got)
                stats["cards"] += len(got)
                print(f"  [{i:>4}/{len(snaps)}] {ts}  {len(got):>3} cards  "
                      f"coverage {sum(g['extract_coverage'] for g in got)/len(got):.2f}")
            # Position prints on a fixed beat, NOT only when a capture yields cards. The
            # first version printed only on cards or failures, so a run of JS shells and a
            # wedged process produced identical output: nothing. One of these runs hung for
            # 21 minutes and looked exactly like healthy work through a long shell stretch.
            if i % 20 == 0:
                print(f"  [{i:>4}/{len(snaps)}] {ts}  ..{stats['cards']:,} cards, "
                      f"{stats['shells']:,} shells, {stats['failed']:,} failed")
            if a.write and stats["captures"] % FLUSH_EVERY == 0 and pending:
                landed += flush(pending)
                print(f"    ... flushed, {landed:,} sightings landed so far")
                pending = []
            time.sleep(a.sleep)

    print(f"\ncaptures {stats['captures']:,}  with cards "
          f"{stats['captures']-stats['shells']-stats['failed']:,}  "
          f"JS shells {stats['shells']:,}  failed {stats['failed']:,}")
    print(f"card observations parsed: {stats['cards']:,}")
    if not all_rows:
        print("nothing parsed")
        sys.exit(1)

    # one advert seen in N captures is N sightings; observation_id already carries the
    # capture time, so identical ids only occur if the same capture was read twice
    uniq = {r["observation_id"]: r for r in all_rows}
    ads = {r["source_listing_id"] for r in all_rows}
    print(f"distinct sightings: {len(uniq):,}   distinct adverts: {len(ads):,}")
    priced = [r for r in uniq.values() if r["price"] and r["built_m2"]]
    print(f"with price and surface: {len(priced):,}")
    if priced:
        yrs = sorted({r['observed_at'][:4] for r in priced})
        print(f"year span: {yrs[0]} to {yrs[-1]}  ({len(yrs)} years)")

    if not a.write:
        print("\nDRY RUN. Nothing written. Re-run with --write.")
        return

    landed += flush(pending)
    tbl = lancedb.connect(LAKE).open_table(TABLE)
    print(f"\n{TABLE}: {tbl.count_rows():,} rows total, {landed:,} idealista sightings "
          f"landed this run")
    print("listings_fact NOT rebuilt: it cannot yet tell an archival sighting from a live "
          "one. Gate it on crawl_run_id LIKE 'archive:%' first.")


if __name__ == "__main__":
    main()
