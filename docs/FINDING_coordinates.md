# The coordinate gap, and the silent bug underneath it

2026-07-29. Two defects, one found by looking and one found only because the test
for the first refused to accept "the value is present" as "the value is right".

## What started it

`listings_fact` carried `lat`/`lon` on 8,819 of 16,354 rows, 53.9%. The split was
not random:

| source | rows | with coordinates |
|---|---|---|
| fotocasa.es | 8,234 | 8,231 |
| pisos.com | 8,056 | 585 |
| habitaclia.com | 67 | 3 |

The same 53.9% wall also sat on `days_on_market`, `is_rented_with_tenants`,
`is_new_construction` and `is_auctioned`, which is most of what a location aware
valuation model and the client's tenanted-stock question both need.

## Hypotheses

**H1** the pisos parser fails to read fields its pages carry.
**H2** pisos does not publish them, so it is a source limitation and no fix exists.

H2 had to be ruled out before touching code, because if it were true the honest
answer was to change the plan, not the parser.

## What the pages actually contain

fotocasa's contract has `strategy: json_script` and reads a JSON payload, which is
why it gets everything. pisos has `strategy: html_crawl` and reads only card DOM.

Every cached pisos page carries **thirty `<script type="application/ld+json">`
blocks, one per card**, each a schema.org `SingleFamilyResidence` with a
`geo.latitude` / `geo.longitude` pair and a `url` that joins back to the card.

So **H1 for coordinates**: the data was there and nothing asked for it.

**H2 holds for the flags.** No occurrence of `alquilado`, `inquilino` or `nuda` on
the result pages. Tenanted, bare ownership and auction status are not on pisos
result cards at all, so those need the detail page or another source. Do not plan
around recovering them from the list crawl.

## The fix

Contract declared, not coded, matching how everything else in this runtime works:

```json
"ld_json": {
  "join": "url",
  "fields": {"lat": "geo.latitude", "lon": "geo.longitude", "address_raw": "name"}
}
```

`agents/extract.py` builds a url-path index of LD blocks once per page and fills
only fields the DOM did not already yield, so the card stays the source of truth
and a contract that later learns to read a field from markup silently wins.
Joining on URL **path** lets the absolute card href and the relative LD url meet.

## The bug this uncovered

With coordinates flowing, the regression sweep failed: 364 of 1,825 outside
Barcelona province. Two separate causes, and neither was the new code.

**1. Spanish locale decimals.** 18 of 61 pages serve `41,4094` rather than
`41.4094`. `to_number` already handles this. My test used bare `float()` and was
therefore testing something production does not do. Test was wrong, not the code.
364 down to 15.

**2. `to_number` destroys coordinates with exactly three decimals.** This one is
real, was already in the pipeline, and is silent:

```
to_number('529.000') = 529000.0     correct, a price
to_number('41.461')  =  41461.0     a coordinate, now off the map
```

A bare dot is ambiguous, and `to_number` resolves it toward a thousands separator
because for a price that is right. For a coordinate it is a catastrophe, and it
would have poisoned any spatial feature far out of proportion to its ~1% rate,
since a single point at 41461 dominates a nearest-neighbour calculation.

Fixed with `normalise.to_coord(raw, limit)`: both `.` and `,` are decimal points,
because latitude is bounded at 90 and longitude at 180 so a coordinate never
carries a thousands separator, and anything outside the bound returns None rather
than being stored as a fact.

**No historical corruption.** fotocasa's coordinates arrive as JSON floats and skip
the string path entirely, which is why the 8,819 existing rows are sound. The bug
would have landed the moment pisos coordinates started flowing, which is now.

## Verified

`tests/test_pisos_ldjson.py` pins the unit case against a cached page, so it runs
offline and cannot pass because a live page changed.
`tests/test_extract_regression.py` sweeps all three sources over 139 cached pages:
every source still extracts, every source still meets its own coverage threshold,
and every coordinate is inside the province envelope.

```
source       pages   cards  coverage  with geo   geo %  bad geo
pisos           61    1826      98%      1825   100%        0
fotocasa        61    1694     100%      1694   100%        0
habitaclia      17     111      97%         0     0%        0
```

Run both with the lakehouse venv, which is the only one on this box carrying both
`selectolax` and `pyarrow`:

    /mnt/projects/Deathstar-Lakehouse/.venv/bin/python tests/test_extract_regression.py

## Still open

* The stored rows do not have pisos coordinates yet. Extraction is fixed; the
  next crawl writes them. A backfill from `/mnt/coldtier/barcelona-re/cache/pisos`
  would fill them without re-crawling.
* habitaclia yields no coordinates and only 67 rows total. It is also the source
  that stopped between 28 and 29 July. Worth deciding whether to keep it.
* This project is not a git repository, so none of this is under version control.

## Backfill applied 2026-07-29

Snapshot first, since `listing_observation` is the evidence layer and cannot be
regenerated: `/mnt/coldtier/barcelona-re/snapshots/listing_observation_pre_coordbackfill_20260729.parquet`
(63,220 rows, 54 columns, 1.07 GB zstd).

`etl/backfill_pisos_coords.py`, dry run by default. It fills only rows where lat
IS NULL, validates every candidate against the province envelope before writing,
and proves column-by-column that the payload differs from the stored row in
lat/lon only, because `merge_insert().when_matched_update_all()` replaces whole
rows.

    cache: 544 pages -> 10,266 listing URLs with a valid pair (0 rejected)
    fillable from cache: 25,251 of 25,288 pisos rows missing coordinates
    rows      63,220 -> 63,220   unchanged
    with geo  37,820 -> 63,071   +25,251
    out of envelope after: 0

Then `etl/build_listings_fact.py` re-derived the spine, which is the correct
order: patch the evidence additively, rebuild what is derived from it.

| column | before | after |
|---|---|---|
| `lat` | 53.9% | **99.4%** |
| `codi_barri` | 61% | **81.5%** |

The barri gain is the larger prize and was not the goal. Coordinates let barri
resolve by point-in-polygon at confidence 1.0 rather than by matching portal
free-text, so 11,730 of the 11,784 resolved rows are now polygon-derived.

`listings_fact` fell 16,354 -> 14,458 rows. That is the matcher recognising the
same physical property across portals now that it has coordinates, not data
loss: all 63,220 observations are intact and the table is fully derived.
