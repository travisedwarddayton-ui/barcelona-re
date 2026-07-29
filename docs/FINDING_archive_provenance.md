# idealista, and why an archival sighting must never enter `listings_fact`

2026-07-29. How idealista listings get into this project, what they are worth, and the
one rule that keeps them from quietly corrupting every number the app shows.

## Why the archive, and not the site

Three routes were measured before choosing:

| route | result |
|---|---|
| live listing pages | **HTTP 403** (DataDome), and `robots.txt` carries `Disallow: /*/pagina-*.htm` |
| `robots.txt` itself | HTTP 200 from the same egress |
| `/news/` | HTTP 200 from the same egress |

Egress at the time was `AS208172 Proton AG`, a VPN ASN. The earlier note in
`idealista_news_index.py` reads the 403 as a routing problem and parks on getting a
clean exit node. `robots.txt` settles it independently: the paginated result surface is
disallowed to every user-agent, so a cleaner IP would not make the crawl permitted, only
undetected. And `/news/` answering 200 from the *same blocked ASN* shows the difference
is not the address, it is that idealista serves one surface openly and defends the other.

The Internet Archive is a different host serving its own captures of those pages. Reading
it defeats nothing and touches none of idealista's infrastructure.

## What the captures actually contain

Measured, one capture per year, plain search URL:

| year | bytes | cards | stated city total |
|---|---|---|---|
| 2012–2014 | ~100 KB | 0 | digits not parsed |
| 2015 | 113 KB | 0 | 12,979 |
| 2016 | 345 KB | 30 | 13,328 |
| 2017 | 286 KB | 30 | 10,978 |
| 2018 | 292 KB | 30 | 15,091 |
| 2019 | 331 KB | 30 | 18,519 |
| 2020 | 351 KB | 30 | 16,858 |
| 2021 | 251 KB | 30 | 19,255 |
| 2022, 2024-07, 2025, 2026 | 33–52 KB | 0 | — |

Capture quality is **per snapshot, not per year**: `20240118132427` is a full 348 KB page
with 30 cards while `20240705170242` is a 52 KB JS shell. Do not filter by year, and do
not trust the CDX `length` field as a proxy either — it is the compressed WARC record and
does not separate the two populations cleanly. Fetch, count cards, keep what parses.
`etl/idealista_archive.py` reports shells separately for exactly this reason.

## What it is worth, and what it is not

Each capture is **page one of a relevance-sorted result set**: 30 adverts drawn from a
market carrying roughly 15,000. That is a sample with a selection rule nobody controls.

* **Never** compute a median €/m² from it and present it as the market. That is the same
  class of error as the five wrong rows in `bcn_idealista_price_index`.
* **Do** use it for identity. An advert seen in 2018 and one seen today can resolve to the
  same physical unit through `block_key`, and that is the only asking-price history this
  project can obtain at any price. Closing prices remain unavailable on every route.

The card itself is rich: `data-adid` is a stable listing id, and the title is positional,
`"{type} en {street}, {barri}, Barcelona"`, so it yields a street name on every card,
which fotocasa and pisos frequently do not. Measured on 30 cards: coverage 1.0, street
30/30, zero `block_key` values with an empty street component.

Two parser traps, both found on the first thirty cards and both fixed positionally
rather than by pattern:

1. `parse_location()` splits on the hyphen, and `Sant Gervasi - La Bonanova` is **one**
   barri. Splitting it invented a district that does not exist.
2. `parse_street()` requires a way type, and idealista often omits it
   (`Dúplex en Abdó Terradas, ...`). That left `street` empty and pushed the street name
   into the barri field. Not cosmetic: `block_key` is `street|m2_bucket|floor`, so an
   empty street destroys the dedup this load exists to feed.

## The rule

`listings_fact` answers **"what is on the market now"**. Every surface reads it that way:
the sourcing grid, the ACM comps, the heat map, and the headline count on the market page.

Archival rows carry `crawl_run_id = "archive:<capture timestamp>"` and an `observed_at`
of the capture date. `etl/build_listings_fact.py` now excludes them in `load()` and logs
how many it held back. Without that gate the next rebuild would fold 2015-era adverts
into the current-market figures, and nothing on screen would show it had happened.

A historical build is a separate, deliberate job. It is not a side effect of running the
current one.

## The trap in the write path

`listing_observation` is written with
`merge_insert(...).when_matched_update_all().when_not_matched_insert_all()` and **no**
delete-by-source clause. Rows already in the table that a later run does not re-emit
therefore survive. If a parser defect is found and the extractor is corrected, a plain
re-run will **not** remove the bad rows — they are simply never matched. Delete by
`source_id = 'idealista' AND crawl_run_id LIKE 'archive:%'` first, then re-run. This is
the same shape as the defect recorded in `FINDING_listing_status.md`: a fix that looks
applied and is not.

## Still open

* 2012–2015 markup is a different shape and yields no cards under the current contract.
  It needs its own version if the series is wanted back that far.
* The stated city-wide advert count is parseable from 2015 onward and is a clean supply
  series in its own right, one number per capture, no card extraction. It does **not**
  join to the notarial transaction series: notarial data runs 2021-2026 and the usable
  captures run 2015-2021, so the two overlap on a single year and historical months-of-
  inventory cannot be built from them.
