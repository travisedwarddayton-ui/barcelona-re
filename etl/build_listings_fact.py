#!/usr/bin/env python3
"""listing_observation  ->  listings_fact : one row per deduplicated listing.

Derived, not authoritative. The observation table stays immutable, and this runs
from scratch each time, so improving the matcher re-clusters history instead of
leaving old decisions fossilised.

BLOCKING, chosen by measurement rather than intuition. Against the 294,257 row
energy register, street+m2+floor resolved 86.4 percent of Barcelona units
uniquely and looked like the obvious key. It is not usable as one: habitaclia
does not publish the floor, so a floor-bearing key SPLITS pairs that are
provably the same flat. Verified on live data: pelai 70m2 500,000 EUR and
lepant 64m2 399,000 EUR each appear on fotocasa and habitaclia with identical
price, area and rooms, and only street+m2 brings them together.

So floor drops to a scoring signal and three blocks run in parallel:

  B1  street + m2 bucket        strongest, needs a parsed street
  B2  geo cell + m2 bucket      for rows with coordinates but no street
  B3  barri + m2 bucket + rooms fallback when only the neighbourhood is known

SCORING inside a block. Nothing is merged on the block alone, because a block is
a candidate set, not a decision.

  identical image bytes (sha256)   +6   decisive on its own
  perceptual hash within Hamming 8 +4   survives portal re-encoding
  price within 2 percent           +3
  same rooms / same baths          +1 each
  area within 2 m2                 +1
  same property type               +1
  coordinates within 150 m         +2
  floors stated AND different      -5   a real contradiction, not a gap

Merge at >= 6. A floor stated differently on two rows is evidence against; a
floor missing on one is no evidence either way, which is exactly why it cannot
be a blocking component.

Clusters are stitched with union-find, and `property_key` anchors on the
earliest-observed member so the key survives new members joining later.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import itertools
import math
import os
import pathlib
import re
import sys
from typing import Annotated, TypedDict

import lancedb
import pyarrow as pa
from langgraph.graph import END, START, StateGraph

LAKE = pathlib.Path("/mnt/projects/Deathstar-Lakehouse/lance/Bartholdi")
SRC = "listing_observation"
DST = "listings_fact"

# listings_fact answers "what is on the market now", and every surface in the app reads
# it that way: the sourcing grid, the ACM comps, the heat map and the headline count.
# etl/idealista_archive.py lands sightings captured by the Internet Archive as far back
# as 2015, stamped crawl_run_id="archive:<capture>". Those are real observations and the
# evidence layer is the right place for them, but an advert that existed in 2018 is not
# stock a buyer can bid on today. Without this gate the next rebuild would fold them into
# the current-market figures and nothing on screen would show it had happened.
# A historical build is a separate, deliberate job, not a side effect of this one.
ARCHIVE_PREFIX = "archive:"

# Opt-in, and it stays opt-in. Including archival sightings is what gives per-unit price
# history: an advert seen in 2019 and one seen today can resolve to the same block_key,
# and that is the only asking history this project can obtain. The cost is that the fact
# table stops being purely "what is on the market now", so every row gains
# currently_listed and every current-market read has to filter on it. Turning this on
# without that filter in place silently adds sold stock to the headline count.
INCLUDE_ARCHIVAL = os.environ.get("INCLUDE_ARCHIVAL", "") == "1"

MERGE_AT = 6
STRICT_AT = 9          # required when neither row carries usable image evidence
MAX_CLUSTER = 6        # above this, a cluster must be held together by images
HAMMING_MAX = 8
GEO_CELL = 0.0035          # ~350m of latitude, so a cell is a small block group

FACT = pa.schema([
    ("property_key",      pa.string()),   # PK, stable across re-runs
    ("block_key",         pa.string()),
    ("match_method",      pa.string()),   # singleton | B1 | B2 | B3 (+ signals)
    ("match_confidence",  pa.float64()),  # best pairwise score, normalised
    ("n_members",         pa.int32()),

    ("transaction_type",  pa.string()),
    ("property_type",     pa.string()),

    ("street",            pa.string()),
    ("street_number",     pa.string()),
    ("postcode",          pa.string()),
    ("barri",             pa.string()),
    ("codi_barri",        pa.int32()),    # joins re_facts, re_transactions, re_hut
    ("codi_districte",    pa.int32()),
    ("barri_confidence",  pa.float64()),  # 1.0 when geometric, else the postcode share
    ("nom_barri",         pa.string()),
    ("district",          pa.string()),
    ("barri_method",      pa.string()),   # how codi_barri was resolved, never guessed
    ("lat",               pa.float64()),
    ("lon",               pa.float64()),
    ("geo_precision",     pa.string()),
    ("cadastral_ref",     pa.string()),   # filled by the register-resolution pass

    ("built_m2",          pa.float64()),
    ("rooms",             pa.int32()),
    ("baths",             pa.int32()),
    ("floor",             pa.string()),
    ("energy_rating",     pa.string()),

    # accumulating snapshot: the whole point of a fact table over a landing table
    ("first_seen_at",     pa.string()),
    ("last_seen_at",      pa.string()),
    ("listed_at",         pa.string()),
    ("days_on_market",    pa.int32()),
    ("first_price",       pa.float64()),
    ("current_price",     pa.float64()),
    ("min_price",         pa.float64()),
    ("max_price",         pa.float64()),
    ("price_cut_count",   pa.int32()),
    ("price_cut_pct",     pa.float64()),
    ("price_per_m2",      pa.float64()),
    ("price_unit",        pa.string()),
    ("currency",          pa.string()),
    ("status",            pa.string()),   # active | not_seen_last_crawl
    ("currently_listed",  pa.bool_()),    # has at least one NON-archival sighting
    ("n_archival",        pa.int32()),    # sightings from the Internet Archive

    ("n_sources",         pa.int32()),
    ("sources",           pa.list_(pa.string())),
    ("source_domains",    pa.list_(pa.string())),
    ("primary_source_domain", pa.string()),   # the earliest-observed member
    ("source_listing_ids", pa.list_(pa.string())),
    ("urls",              pa.list_(pa.string())),
    ("agent_names",       pa.list_(pa.string())),
    ("agent_type",        pa.string()),

    ("is_rented_with_tenants", pa.bool_()),
    ("is_new_construction",    pa.bool_()),
    ("is_auctioned",           pa.bool_()),

    ("title",             pa.string()),
    ("description",       pa.string()),

    ("images",            pa.list_(pa.large_binary())),
    ("image_hashes",      pa.list_(pa.string())),
    ("image_count",       pa.int32()),

    ("built_at",          pa.string()),
])


# ---------------------------------------------------------------- helpers

def hamming(a: str, b: str) -> int:
    try:
        return bin(int(a, 16) ^ int(b, 16)).count("1")
    except ValueError:
        return 64


def haversine_m(a, b) -> float:
    if None in (a[0], a[1], b[0], b[1]):
        return float("inf")
    R = 6371000.0
    p1, p2 = math.radians(a[0]), math.radians(b[0])
    dp = p2 - p1
    dl = math.radians(b[1] - a[1])
    h = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * R * math.asin(math.sqrt(h))


def _norm(x: str) -> str:
    import unicodedata
    if not x:
        return ""
    x = "".join(c for c in unicodedata.normalize("NFKD", str(x))
                if not unicodedata.combining(c)).lower()
    return re.sub(r"[^a-z0-9]", "", x)


def m2b(v, w=5):
    return int(v // w * w) if v else None


class DSU:
    def __init__(self):
        self.p = {}

    def find(self, x):
        self.p.setdefault(x, x)
        while self.p[x] != x:
            self.p[x] = self.p[self.p[x]]
            x = self.p[x]
        return x

    def union(self, a, b):
        ra, rb = self.find(a), self.find(b)
        if ra != rb:
            self.p[rb] = ra


def score(a: dict, b: dict) -> tuple[int, list[str]]:
    """Pairwise evidence. Returns (score, signals that fired).

    Hardened after the first run over-merged. A 66-member cluster formed on
    sardenya, one source, prices spanning 569k to 770k, purely on
    price+rooms+baths+area+type+geo. In a dense city those six signals describe
    a MARKET SEGMENT, not a property: same street, same typical floorplan,
    within 150m of each other. Geometry alone must never be sufficient.

    Two rules now carry the weight:
      1. If BOTH rows have photos and share none, that is positive evidence they
         are different properties. Reject outright rather than scoring down.
      2. Without any image evidence available, the bar rises to STRICT_AT and
         the price must match within 0.5 percent, not 2.
    """
    if a["transaction_type"] != b["transaction_type"]:
        return -99, ["different_transaction"]

    s, why = 0, []
    sha_a, sha_b = set(a["image_sha256"] or []), set(b["image_sha256"] or [])
    ha, hb = a["image_hashes"] or [], b["image_hashes"] or []
    img_evidence = False
    if sha_a & sha_b:
        s += 6
        why.append("identical_image")
        img_evidence = True
    elif ha and hb and any(hamming(x, y) <= HAMMING_MAX for x in ha for y in hb):
        s += 4
        why.append("phash")
        img_evidence = True
    elif ha and hb:
        # both photographed, zero overlap: evidence AGAINST, not absence of evidence
        return -99, ["image_conflict"]

    pa_, pb_ = a["price"], b["price"]
    price_delta = (abs(pa_ - pb_) / max(pa_, pb_)) if (pa_ and pb_) else 1.0
    if price_delta <= 0.02:
        s += 3
        why.append("price")

    if a["rooms"] and a["rooms"] == b["rooms"]:
        s += 1
        why.append("rooms")
    if a["baths"] and a["baths"] == b["baths"]:
        s += 1
        why.append("baths")
    if a["built_m2"] and b["built_m2"] and abs(a["built_m2"] - b["built_m2"]) <= 2:
        s += 1
        why.append("area")
    if a["property_type"] and a["property_type"] == b["property_type"]:
        s += 1
        why.append("type")

    d = haversine_m((a["lat"], a["lon"]), (b["lat"], b["lon"]))
    if d <= 150:
        s += 2
        why.append("geo")

    # a floor stated differently is a contradiction; a floor missing is silence
    if a["floor"] and b["floor"] and a["floor"] != b["floor"]:
        s -= 5
        why.append("floor_conflict")

    if not img_evidence:
        # geometry-only merges must clear a much higher bar and an exact price
        if s < STRICT_AT or price_delta > 0.005:
            return -99, why + ["geometry_only_insufficient"]
        why.append("strict_no_image")

    return s, why


# ---------------------------------------------------------------- graph

def _extend(x, y):
    return (x or []) + (y or [])


class S(TypedDict, total=False):
    obs: list
    blocks: dict
    pairs: list
    clusters: list
    rows: list
    log: Annotated[list, _extend]


def load(_s: S) -> S:
    db = lancedb.connect(LAKE)
    t = db.open_table(SRC)
    cols = [f.name for f in t.schema]          # images included; we carry them forward
    obs = t.to_lance().to_table(columns=cols).to_pylist()
    if INCLUDE_ARCHIVAL:
        arch = sum(1 for o in obs
                   if str(o.get("crawl_run_id") or "").startswith(ARCHIVE_PREFIX))
        return {"obs": obs,
                "log": [f"loaded {len(obs):,} observations",
                        f"INCLUDING {arch:,} archival sightings: rows will carry "
                        f"currently_listed, and every current-market read MUST filter on it"]}
    live = [o for o in obs if not str(o.get("crawl_run_id") or "").startswith(ARCHIVE_PREFIX)]
    held = len(obs) - len(live)
    return {"obs": live,
            "log": [f"loaded {len(live):,} live observations",
                    f"held back {held:,} archival sightings (crawl_run_id "
                    f"{ARCHIVE_PREFIX}*): this table is the CURRENT market"]}


def block(s: S) -> S:
    """Three blocking passes. A pair only needs to co-occur in one of them."""
    b1, b2, b3 = {}, {}, {}
    for i, o in enumerate(s["obs"]):
        a = m2b(o["built_m2"])
        if a is None:
            continue
        if o["street"]:
            b1.setdefault(("B1", o["street"], a, o["transaction_type"]), []).append(i)
        if o["lat"] is not None:
            cell = (round(o["lat"] / GEO_CELL), round(o["lon"] / GEO_CELL))
            b2.setdefault(("B2", cell, a, o["transaction_type"]), []).append(i)
        if o["barri_raw"]:
            b3.setdefault(("B3", o["barri_raw"], a, o["rooms"], o["transaction_type"]),
                          []).append(i)
    blocks = {**b1, **b2, **b3}
    multi = {k: v for k, v in blocks.items() if len(v) > 1}
    return {"blocks": multi,
            "log": [f"blocks: B1={len(b1):,} B2={len(b2):,} B3={len(b3):,}, "
                    f"{len(multi):,} contain more than one observation"]}


def compare(s: S) -> S:
    obs, pairs, seen = s["obs"], [], set()
    capped = 0
    for key, idxs in s["blocks"].items():
        if len(idxs) > 60:            # runaway block, log rather than silently truncate
            capped += 1
            idxs = idxs[:60]
        for i, j in itertools.combinations(sorted(idxs), 2):
            if (i, j) in seen:
                continue
            seen.add((i, j))
            sc, why = score(obs[i], obs[j])
            if sc >= MERGE_AT:
                pairs.append((i, j, sc, key[0], why))
    log = [f"compared {len(seen):,} candidate pairs, {len(pairs):,} merge at >= {MERGE_AT}"]
    if capped:
        log.append(f"WARNING {capped} oversized blocks truncated to 60 members")
    return {"pairs": pairs, "log": log}


def cluster(s: S) -> S:
    dsu = DSU()
    for i in range(len(s["obs"])):
        dsu.find(i)

    # Identity first. Two observations of the SAME advert are the same listing by
    # definition, not by evidence, and must be unioned before any scoring. Missing
    # this let one ad crawled twice produce two clusters sharing an anchor, which
    # collided on property_key at write time.
    by_ad = {}
    for i, o in enumerate(s["obs"]):
        by_ad.setdefault((o["source_id"], o["source_listing_id"]), []).append(i)
    for idxs in by_ad.values():
        for j in idxs[1:]:
            dsu.union(idxs[0], j)
    meta = {}
    for i, j, sc, method, why in s["pairs"]:
        dsu.union(i, j)
        for k in (i, j):
            prev = meta.get(k, (0, "", []))
            if sc > prev[0]:
                meta[k] = (sc, method, why)
    groups = {}
    for i in range(len(s["obs"])):
        groups.setdefault(dsu.find(i), []).append(i)

    # Cohesion gate. Union-find chains A~B~C into one cluster even when A and C
    # were never compared favourably. A large cluster with no image edge holding
    # it together is a chain, not a property, so it is dissolved back to
    # singletons rather than silently shipped.
    img_edges = {}
    for i, j, sc, method, why in s["pairs"]:
        if "identical_image" in why or "phash" in why:
            img_edges.setdefault(dsu.find(i), 0)
            img_edges[dsu.find(i)] += 1
    dissolved = 0
    for root in list(groups):
        if len(groups[root]) > MAX_CLUSTER and not img_edges.get(root):
            # dissolve to per-ADVERT groups, never per-observation: two crawls of
            # one ad must stay together or they collide on property_key
            per_ad = {}
            for i in groups.pop(root):
                o = s["obs"][i]
                per_ad.setdefault((o["source_id"], o["source_listing_id"]), []).append(i)
            for ad, idxs in per_ad.items():
                groups[("solo",) + ad] = idxs
            dissolved += 1
    sizes = {}
    for g in groups.values():
        sizes[len(g)] = sizes.get(len(g), 0) + 1
    return {"clusters": [(g, meta) for g in groups.values()],
            "log": [f"dissolved {dissolved} oversized image-less chains back to singletons",
                    f"{len(groups):,} clusters from {len(s['obs']):,} observations",
                    f"cluster size histogram: {dict(sorted(sizes.items()))}"]}


def aggregate(s: S) -> S:
    now = dt.datetime.now().astimezone().isoformat(timespec="seconds")
    latest_crawl = max((o["observed_at"] for o in s["obs"]), default="")
    rows = []
    for members, meta in s["clusters"]:
        ms = [s["obs"][i] for i in members]
        ms.sort(key=lambda o: o["observed_at"])

        def first(field, default=None):
            for o in ms:
                v = o.get(field)
                if v not in (None, "", []):
                    return v
            return default

        prices = [o["price"] for o in ms if o["price"]]
        by_time = [(o["observed_at"], o["price"]) for o in ms if o["price"]]
        cuts = sum(1 for a, b in zip(by_time, by_time[1:]) if b[1] < a[1])
        cuts += sum(1 for o in ms if o.get("price_reduced"))
        first_p = by_time[0][1] if by_time else None
        cur_p = by_time[-1][1] if by_time else None

        richest = max(ms, key=lambda o: o["image_count"] or 0)
        anchor = min(ms, key=lambda o: (o["observed_at"], o["source_id"],
                                        o["source_listing_id"]))
        pkey = hashlib.sha256(
            f"{anchor['source_id']}|{anchor['source_listing_id']}".encode()).hexdigest()[:24]

        sc, method, why = 0.0, "singleton", []
        for i in members:
            if i in meta and meta[i][0] > sc:
                sc, method, why = meta[i]
        built = first("built_m2")

        rows.append({
            "property_key": pkey,
            "block_key": first("block_key", ""),
            "match_method": method + (":" + ",".join(why) if why else ""),
            "match_confidence": round(min(sc / 12.0, 1.0), 3) if sc else 0.0,
            "n_members": len(ms),
            "transaction_type": first("transaction_type", "sale"),
            "property_type": first("property_type", "other"),
            "street": first("street", ""),
            "street_number": first("street_number", ""),
            "postcode": first("postcode", ""),
            "barri": first("barri_raw", ""),
            "district": first("district_raw", ""),
            "lat": first("lat"), "lon": first("lon"),
            "geo_precision": first("geo_precision", "none"),
            "cadastral_ref": "",
            "built_m2": built,
            "rooms": first("rooms"), "baths": first("baths"),
            "floor": first("floor", ""), "energy_rating": first("energy_rating", ""),
            "first_seen_at": ms[0]["observed_at"],
            "last_seen_at": ms[-1]["observed_at"],
            "listed_at": first("listed_at", ""),
            "days_on_market": first("listed_since_days"),
            "first_price": first_p, "current_price": cur_p,
            "min_price": min(prices) if prices else None,
            "max_price": max(prices) if prices else None,
            "price_cut_count": cuts,
            "price_cut_pct": (round((first_p - cur_p) / first_p * 100, 2)
                              if first_p and cur_p and first_p > cur_p else 0.0),
            "price_per_m2": (round(cur_p / built, 2) if cur_p and built else None),
            "price_unit": first("price_unit", "total"),
            "currency": "EUR",
            "status": ("active" if ms[-1]["observed_at"] == latest_crawl
                       else "not_seen_last_crawl"),
            # A property is on the market now only if something other than the archive
            # has seen it. An advert last sighted by a 2019 capture is history, not stock.
            "currently_listed": any(
                not str(o.get("crawl_run_id") or "").startswith(ARCHIVE_PREFIX) for o in ms),
            "n_archival": sum(
                1 for o in ms
                if str(o.get("crawl_run_id") or "").startswith(ARCHIVE_PREFIX)),
            "n_sources": len({o["source_id"] for o in ms}),
            "sources": sorted({o["source_id"] for o in ms}),
            "source_domains": sorted({o.get("source_domain") or "" for o in ms} - {""}),
            "primary_source_domain": anchor.get("source_domain") or "",
            "source_listing_ids": [f"{o['source_id']}:{o['source_listing_id']}" for o in ms],
            "urls": [o["url"] for o in ms if o["url"]][:6],
            "agent_names": sorted({o["agent_name"] for o in ms if o["agent_name"]}),
            "agent_type": first("agent_type", "unknown"),
            "is_rented_with_tenants": first("is_rented_with_tenants"),
            "is_new_construction": first("is_new_construction"),
            "is_auctioned": first("is_auctioned"),
            "title": first("title", ""), "description": first("description", ""),
            "images": richest["images"] or [],
            "image_hashes": richest["image_hashes"] or [],
            "image_count": richest["image_count"] or 0,
            "built_at": now,
        })
    keys = [r["property_key"] for r in rows]
    assert len(keys) == len(set(keys)), (
        f"property_key collision: {len(keys)} rows, {len(set(keys))} distinct")
    return {"rows": rows, "log": [f"aggregated {len(rows):,} fact rows, keys unique"]}


def enrich_barri(s: S) -> S:
    """Resolve codi_barri via re_postcode_barri, the point-in-polygon crosswalk.

    Two routes, tried in order, and neither invents an answer:
      name   the listing already names its barri (fotocasa publishes
             address.neighborhood), so match it against the crosswalk's nom_barri
      pc     otherwise take the DOMINANT barri for the postcode

    Postcodes and barris do not nest, which is why the crosswalk is probabilistic
    and carries share_of_postcode. A postcode whose dominant barri holds only a
    thin majority is resolved but labelled `pc_weak`, so a downstream aggregate
    can exclude it rather than inherit a coin flip silently.
    """
    import duckdb
    db = lancedb.connect(LAKE)
    names = getattr(db.list_tables(), "tables", db.list_tables())
    if "re_postcode_barri" not in names:
        for r in s["rows"]:
            r.update(codi_barri=None, nom_barri="", codi_districte=None,
                     barri_method="crosswalk_missing", barri_confidence=0.0)
        return {"log": ["re_postcode_barri absent, codi_barri left null"]}

    # Primary route: point in polygon. Measured on 4,000 geolocated listings,
    # 3,998 resolve (100.0 percent) and not one disagreed with the polygon
    # geographically. Every apparent mismatch was the PORTAL's label being loose
    # free text: "Parc de Montjuic" (a park, not a barri) for el Poble-sec,
    # "Galvany" for Sant Gervasi - Galvany, "Putget" for Putxet. So geometry wins
    # and the portal's barri string is never used as a join key.
    try:
        sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
        from barri_geo import BarriIndex
        geo = BarriIndex()
    except Exception as e:                                  # noqa: BLE001
        geo = None
        print(f"  barri polygons unavailable ({type(e).__name__}), falling back")

    x = db.open_table("re_postcode_barri").to_lance().to_table().to_pylist()
    by_name, by_pc = {}, {}
    for r in x:
        by_name.setdefault(_norm(r["nom_barri"]), (r["codi_barri"], r["nom_barri"]))
        cur = by_pc.get(r["postcode"])
        if cur is None or r["share_of_postcode"] > cur[2]:
            by_pc[r["postcode"]] = (r["codi_barri"], r["nom_barri"], r["share_of_postcode"])

    hit = {"pip": 0, "name": 0, "pc": 0, "pc_weak": 0, "none": 0}
    for r in s["rows"]:
        e = geo.lookup(r.get("lat"), r.get("lon")) if geo else None
        if e:
            r.update(codi_barri=e["codi_barri"], nom_barri=e["nom_barri"],
                     codi_districte=e["codi_districte"], district=e["nom_districte"],
                     barri_method="point_in_polygon", barri_confidence=1.0)
            hit["pip"] += 1
            continue
        n = by_name.get(_norm(r["barri"]))
        if n:
            r.update(codi_barri=n[0], nom_barri=n[1], codi_districte=None,
                     barri_method="name", barri_confidence=1.0)
            hit["name"] += 1
            continue
        # postcodes do not nest inside barris: 145 of 291 span more than one, so
        # this route is a weighted guess and says so in barri_confidence
        pc = r.get("postcode") or ""
        p = by_pc.get(pc) if pc.startswith("08") else None
        if p:
            m = "pc" if p[2] >= 0.5 else "pc_weak"
            r.update(codi_barri=p[0], nom_barri=p[1], codi_districte=None,
                     barri_method=m, barri_confidence=round(p[2], 4))
            hit[m] += 1
            continue
        r.update(codi_barri=None, nom_barri="", codi_districte=None,
                 barri_method="unresolved", barri_confidence=0.0)
        hit["none"] += 1

    tot = max(len(s["rows"]), 1)
    resolved = tot - hit["none"]
    return {"log": [f"barri resolved on {resolved:,}/{tot:,} ({resolved/tot:.0%}): "
                    f"polygon {hit['pip']:,}, name {hit['name']:,}, "
                    f"postcode {hit['pc']:,}, weak postcode {hit['pc_weak']:,}, "
                    f"unresolved {hit['none']:,}"]}


def emit(s: S) -> S:
    db = lancedb.connect(LAKE)
    data = pa.Table.from_pylist(s["rows"], schema=FACT)
    names = getattr(db.list_tables(), "tables", db.list_tables())
    if DST not in names:
        tbl = db.create_table(DST, data=data)
        action = "created"
    elif [f.name for f in db.open_table(DST).schema] != [f.name for f in FACT]:
        # listings_fact is FULLY DERIVED from listing_observation, which is intact
        # and is the evidence layer. So when the matcher grows a column the table
        # is rebuilt rather than patched: SQL-expression defaults cannot create a
        # list-typed column, and a half-migrated derived table is worse than a
        # rebuilt one. This is never done to listing_observation, which is
        # migrated additively because it cannot be regenerated.
        tbl = db.create_table(DST, data=data, mode="overwrite")
        action = "rebuilt (schema changed)"
    else:
        tbl = db.open_table(DST)
        # listings_fact is DERIVED and rebuilt in full, so a key we no longer
        # produce is a retracted cluster, not history. Full MERGE semantics keep
        # the table equal to the computation instead of accumulating stale keys
        # from earlier, worse matchers.
        (tbl.merge_insert("property_key").when_matched_update_all()
            .when_not_matched_insert_all()
            .when_not_matched_by_source_delete()
            .execute(data))
        tbl.optimize()
        action = "upserted"
    return {"log": [f"{action} {DST}: {tbl.count_rows():,} rows"]}


def build():
    g = StateGraph(S)
    for name, fn in [("load", load), ("block", block), ("compare", compare),
                     ("cluster", cluster), ("aggregate", aggregate),
                     ("enrich_barri", enrich_barri), ("emit", emit)]:
        g.add_node(name, fn)
    g.add_edge(START, "load")
    for a, b in [("load", "block"), ("block", "compare"), ("compare", "cluster"),
                 ("cluster", "aggregate"), ("aggregate", "enrich_barri"),
                 ("enrich_barri", "emit")]:
        g.add_edge(a, b)
    g.add_edge("emit", END)
    return g.compile()


if __name__ == "__main__":
    out = build().invoke({"log": []}, {"recursion_limit": 50})
    for line in out["log"]:
        print(" ", line)
