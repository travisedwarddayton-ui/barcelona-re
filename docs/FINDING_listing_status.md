# `listings_fact.status` cannot answer "is this listing still live"

2026-07-29. Found while confirming the figure the BRI app puts on screen as
"Active listings". The number was right. The word was not, and the column that
looks like it could fix that is the reason it cannot.

## The claim under test

The app showed **12,987 Active listings**, caption "in scope, of 14,458 deduped",
and the sourcing grid said "12,987 live listings".

Recomputed off disk with the app's own scope filter (residential plus small
office, `price_per_m2` in (1000, 20000), `built_m2` > 20, portal types dropped):

```
listings_fact rows on disk   14,458
in scope                     12,987
excluded                      1,471
```

The count reproduces exactly. Nothing was wrong with the arithmetic.

## What "Active" would have to mean

Nothing in the read path filters on liveness. The app counts every deduped row
in scope, whether or not the advert still exists. The obvious fix was to filter
on the column built for it:

```
status
  not_seen_last_crawl    14,402
  active                     56
```

56 active listings in a city of 14,458 is not a market fact. It is
`build_listings_fact.py`:

```python
latest_crawl = max((o["observed_at"] for o in s["obs"]), default="")
...
"status": ("active" if ms[-1]["observed_at"] == latest_crawl
           else "not_seen_last_crawl"),
```

`observed_at` is a per-observation wall-clock stamp at **second** precision, not
a crawl-run identifier. `latest_crawl` is therefore the single newest instant in
the entire corpus, and a listing is "active" only if its own last sighting
landed in that exact second.

Confirmed against the evidence layer:

```
listing_observation rows            63,220
distinct observed_at                 1,862
max(observed_at)      2026-07-29T04:23:02+02:00
rows at that exact timestamp            56
fact rows with last_seen_at == max       56
```

The 56 are one page of cards fetched in the final second of the run. Every other
listing in Barcelona is marked `not_seen_last_crawl` regardless of whether it is
still advertised. The column measures when the crawler stopped, not what the
market did.

## Why the corpus cannot answer it either

Every observation sits inside one window, 2026-07-28T19:09 to 2026-07-29T04:23.
There is no earlier crawl to diff against, so "seen last time and not this time"
has no prior term. The honest statement available today is the corpus date, not
a per-listing verdict.

## Fixes

**In the app, now** (`~/reversing/bri`, commit alongside this). The KPI is
"Listings in scope", captioned "of 14,458 de-duplicated, as of 29 Jul 2026";
the grid says "listings in scope ... last crawled 29 Jul 2026". Same number,
a claim the data supports. `data.last_crawl()` reads `max(last_seen_at)` and
carries this reasoning in its docstring so nobody reinstates "live".

**Here, when the crawler next changes.** Stamp each run with an id at launch and
carry it on every observation, then `status` becomes a real diff: seen in run N
and not in run N+1. Until a run id exists, do not filter on `status` and do not
present it. Two crawls of the same portal on the same day are two runs, not one
timestamp.

## Also corrected

`webapp/data.py` carried "listings_fact holds 12,998 in-scope rows across 6,358
distinct block_keys" in a comment justifying the bootstrap's cluster resampling.
Post coordinate backfill the true figures are **12,987** and **6,352**. The
argument is unchanged; the numbers were from the 16,354-row build.
