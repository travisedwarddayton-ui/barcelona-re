# barcelona-re

The data build behind a Barcelona real estate intelligence brief: crawl the
portals, resolve one physical property across them, join it to the public
administrative record, and land the result in the lakehouse as a queryable
model. The app that reads it lives in a separate repo; this one only writes.

Nothing here stores the corpus. Raw pages sit on `/mnt/coldtier/barcelona-re/`
and the tables sit in the `Bartholdi` tenant of the Deathstar-Lakehouse, both
outside version control. What is tracked is the code that reproduces them.

## The brief this answers

A private investor buying individual tenanted residential stock, plus some small
offices, in Barcelona. He asked for pricing evolution and the other factors that
move a decision, cut per postal code, per square metre, per building type and
per street, and landed in a dashboard. Everything modelled here traces back to
one of those clauses.

## Shape

    agents/       one contract-driven crawler, not one scraper per portal
      contract.py   a source is a JSON config, not a codebase
      fetch.py      polite HTTP: per-source token bucket, disk cache, circuit breaker
      extract.py    card readers (attr / css / regex / json path / JSON-LD)
      normalise.py  raw card -> canonical observation, plus the dedup block key
      graph.py      crawl -> extract -> heal -> normalise, as a graph
    contracts/    one JSON per portal. Adding portal four is a file, not a module.
    etl/          lakehouse builders, all idempotent, all merge_insert
    tests/        offline regression against cached pages
    docs/         findings worth keeping. Read these before changing the pipeline.

## The two layers

`listing_observation` is the evidence layer: one row per sighting per source,
migrated additively because it cannot be regenerated. `listings_fact` is fully
derived from it and is rebuilt rather than patched. Everything downstream
follows that rule.

Dedup key is `street + area bucket + floor`. Measured against the 294k-row
energy certificate register, street alone resolves 49.9% of buckets to one unit,
street plus area 66.0%, street plus area plus floor 86.4%. The residual is what
image hashing resolves, which is why images are carried.

## Reading it

The canonical model is queryable, not prose. Before writing SQL against any of
this:

    SELECT * FROM re_catalog            -- 21 entities: what exists, what is a gap
    SELECT * FROM re_catalog_columns    -- join keys and the per-column gotchas

`docs/CATALOG.md` is the human-readable counterpart.

## Things that will bite you

Documented at length in `docs/`, but the short list:

* **Portal asking rents are not achievable rents in Barcelona.** The city is a
  *zona de mercat residencial tens* under Ley 12/2023, so rent is capped at the
  lower of the previous contract rent and the SERPAVI index. Any yield model
  built on scraped asks is systematically wrong.
* **Cadastral value is administratively frozen**, roughly 1% over eight years.
  It is a rank signal, never a trajectory.
* **Postcode is not a barri.** 145 of 291 span more than one, so
  `re_postcode_barri` carries weights. Allocate proportionally, never
  dominant-only.
* **`(codi_barri, seccio_censal)` is the census key.** `seccio_censal` alone is
  181 distinct against 1,068 composite, and joining on it alone gives a 6x
  cartesian blowup.
* **Coordinates must not go through `to_number`.** It resolves a bare dot toward
  a thousands separator, which is right for a price and puts `41.461` on another
  continent. Use `to_coord`. See `docs/FINDING_coordinates.md`.

## Environment

The ETL runs on the lakehouse venv, which carries lancedb, duckdb, pyarrow,
pandas, selectolax and scikit-learn:

    /mnt/projects/Deathstar-Lakehouse/.venv/bin/python etl/<script>.py

Tests are offline and read cached pages, so they run without touching a portal:

    /mnt/projects/Deathstar-Lakehouse/.venv/bin/python tests/test_extract_regression.py
