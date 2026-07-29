#!/usr/bin/env python3
"""Canonical landing schema for scraped listings.

`listing_observation` is the evidence layer: immutable, never deduplicated,
one row per (source, source_listing_id, observed_at). `listings_fact` is
derived from it by the resolution graph, so the observation must carry
everything a future matcher might want, including the image bytes. A hash you
cannot recompute is a decision you cannot revisit.

Images are stored as thumbnails (longest edge 256px) rather than originals.
Measured: ~45k observations x ~20 photos at full resolution is ~225GB and
/mnt/projects has 101GB free. At 256px it is ~18GB. Originals stay on the
cold tier, content addressed by sha256.
"""
from __future__ import annotations

import pyarrow as pa

TRANSACTION_TYPES = {"sale", "rent_long", "rent_seasonal", "room", "short_stay"}
PROPERTY_TYPES = {"flat", "house", "penthouse", "duplex", "ground_floor",
                  "studio", "loft", "office", "retail", "land", "building",
                  "garage", "storage", "other"}
AGENT_TYPES = {"agency", "private", "developer", "bank", "unknown"}
GEO_PRECISION = {"exact", "street_number", "street", "block", "district", "none"}

OBSERVATION = pa.schema([
    # identity
    ("observation_id",    pa.string()),   # PK: sha256(source|listing_id|observed_at)
    ("source_id",         pa.string()),   # FK -> real_estate_listings_source
    ("city",              pa.string()),   # explicit scope. Constant today, but this
                                          # is the column a municipality leak shows up in.
    ("source_domain",     pa.string()),   # the publishing site, e.g. fotocasa.es.
                                          # Derived from the contract base_url, not
                                          # hardcoded, so a new source brings its own.
    ("source_listing_id", pa.string()),   # the platform's own id
    ("url",               pa.string()),
    ("observed_at",       pa.string()),   # ISO8601, crawl time
    ("crawl_run_id",      pa.string()),   # groups one agent run
    ("crawl_partition",   pa.string()),   # which partition produced this row.
                                          # Detail URLs carry a FEATURE slug, not a
                                          # geographic one, so coverage cannot be
                                          # attributed from the URL afterwards.

    # offer
    ("transaction_type",  pa.string()),
    ("property_type",     pa.string()),
    ("price",             pa.float64()),
    ("price_unit",        pa.string()),   # total | per_month | per_night
    ("currency",          pa.string()),
    ("price_per_m2",      pa.float64()),

    # physical
    ("built_m2",          pa.float64()),
    ("rooms",             pa.int32()),
    ("baths",             pa.int32()),
    ("floor",             pa.string()),
    ("has_lift",          pa.bool_()),
    ("condition",         pa.string()),
    ("year_built",        pa.int32()),
    ("energy_rating",     pa.string()),

    # geography, the dedup blocking key lives here
    ("address_raw",       pa.string()),
    ("street",            pa.string()),   # normalised street name
    ("street_number",     pa.string()),   # when the source publishes it
    ("postcode",          pa.string()),
    ("district_raw",      pa.string()),
    ("barri_raw",         pa.string()),
    ("lat",               pa.float64()),
    ("lon",               pa.float64()),
    ("geo_precision",     pa.string()),

    # who is selling
    ("agent_name",        pa.string()),
    ("agent_type",        pa.string()),

    # content
    ("title",             pa.string()),
    ("description",       pa.string()),
    ("card_text",         pa.string()),   # raw card text, for re-derivation
    ("raw_attrs",         pa.string()),   # JSON of the source's own attributes

    # images: the dedup workhorse
    ("image_urls",        pa.list_(pa.string())),
    ("image_hashes",      pa.list_(pa.string())),   # dHash, 64-bit hex
    ("image_sha256",      pa.list_(pa.string())),   # exact-bytes identity
    ("images",            pa.list_(pa.large_binary())),  # 256px thumbnails
    ("image_count",       pa.int32()),

    # dedup blocking key, computed at normalise time
    ("block_key",         pa.string()),   # street|m2_bucket|floor

    # history: what the source already knows about this listing's past
    ("listed_at",         pa.string()),   # ISO date the ad first went live
    ("listed_since_days", pa.int32()),    # age in days at observation time
    ("price_reduced",     pa.bool_()),    # source flags an asking-price cut
    ("raw_price",         pa.float64()),  # numeric price when the source gives one
    ("is_rented_with_tenants", pa.bool_()),
    ("is_new_construction",    pa.bool_()),
    ("is_auctioned",           pa.bool_()),

    # provenance
    ("contract_version",  pa.int32()),
    ("extract_coverage",  pa.float64()),  # fraction of expected fields filled
    ("healed",            pa.bool_()),
])

# Fields the extractor is expected to fill on a healthy page. Coverage falling
# below the contract's threshold is the leading indicator of a DOM change and
# is what triggers the heal node, before the row count ever moves.
EXPECTED = ["source_listing_id", "url", "price", "built_m2", "rooms",
            "property_type", "transaction_type", "title", "barri_raw"]
