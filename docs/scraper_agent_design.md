# Listing acquisition: one agent runtime, N source contracts

Design of record, 2026-07-28. Written before any scraper code, per the
engineering order: code level design first, then build.

## The correction to "a scraper per platform"

Per platform agents is right. Per platform CODEBASES is the artifact trap.
Seventy nine hand written scrapers is seventy nine things that rot, because
every portal reshapes its DOM on its own schedule and none of them warn you.

So the unit of work is the **source contract**, not the repository. One agent
runtime, parameterised by a row in `real_estate_listings_source`, instantiated
once per platform with its own state, own rate budget, own health and own
lifecycle. Adding platform eighty is a row plus a contract, not a sprint.

That is the machine. The artifact would be the scrapers.

## Strategy is selected by the source row, not by hand

`access_route` on the source table already partitions the work, which is why
that table stops being a list and becomes the control plane:

    api            vendor or portal API. Authenticated pull, no HTML at all.
    bulk_download  published file. Fetch, diff, load. Cheapest and safest.
    html_crawl     server rendered listing pages. The agent case.
    blocked        probe says no. Marked, surfaced, never retried blind.

An agent instance reads its row, picks the strategy, and never guesses.

## Graph

A single LangGraph, genuinely decomposed. Each node does one thing and is
independently testable and independently retryable.

    plan_crawl     expand the contract into a target URL set:
                   geography x transaction_type x pagination cursor.
                   Emits work items, does no IO.
    fetch          polite HTTP. Per source token bucket, conditional requests
                   (ETag / If-Modified-Since), response cached to
                   /mnt/coldtier so a re-run costs no upstream traffic.
    detect_shape   fingerprint the returned document against the shape hash
                   stored on the contract. Unchanged shape goes straight to
                   extract. Changed shape routes to heal BEFORE wasting an
                   extraction pass.
    extract        deterministic selectors from the contract. Pure function of
                   (html, selector_set). No model in the hot path.
    heal           the only node that calls a model, and only when extract
                   yields below its expected field coverage. Re-derives the
                   selector set from the fetched document, writes it back to
                   the contract with a version bump, then re-runs extract once.
    normalise      map the source's field names and units into the canonical
                   observation schema below. Per source mapping lives in the
                   contract, not in code.
    validate       schema conformance plus range and sanity checks.
                   Failures quarantine to a reject table with the reason.
                   Nothing invalid reaches the warehouse.
    emit           idempotent upsert into `listing_observation`.

`heal` uses the LOCAL vLLM engine (qwen3-30b on :8000). It does not call the
Claude API. Interactive Claude is already in the loop at build time, so an
API self call from a graph node is prohibited.

## The canonical contract every source must satisfy

`listing_observation` is the landing table. Immutable, never deduplicated,
never updated in place. Grain: one row per (source, source_listing_id,
observed_at). This is the evidence layer, and it is what makes the dedup
decision reversible when the matcher improves.

    observation_id        sha of (source_id, source_listing_id, observed_at)
    source_id             FK to real_estate_listings_source
    source_listing_id     the platform's own id, as published
    url                   canonical listing URL
    observed_at           crawl timestamp
    first_seen_at         earliest observation of this source_listing_id
    transaction_type      sale | rent_long | rent_seasonal | room | short_stay
    property_type         flat | house | penthouse | duplex | ground | office | retail | land
    price                 numeric, source currency
    price_unit            total | per_month | per_night
    currency
    built_m2, useful_m2, rooms, baths, floor, has_lift, condition, year_built
    energy_rating         joins to bcn_real_estate_energy_certificate
    address_raw, street, street_number_masked, postcode, district_raw, barri_raw
    lat, lon, geo_precision   exact | street | block | district
    agent_name, agent_type    agency | private | developer | bank
    photo_hashes          list of perceptual hashes. The dedup workhorse.
    title, description
    raw_payload           the source record as fetched, for re-derivation
    contract_version      which selector set produced this row

Two fields carry most of the dedup weight and both must be captured from day
one, because they cannot be recovered later: `photo_hashes` and `raw_payload`.

## Fail closed gates

1. Rate limiter per source, from the contract. Default conservative.
2. Circuit breaker. Two consecutive 403 or 429 responses flips the source to
   `blocked`, halts its agent, and raises it in the ops surface.
3. No anti detection work. No CAPTCHA solving, no residential proxy rotation,
   no browser fingerprint spoofing. If a platform blocks us the answer is the
   licensed route (Casafari, Brainsre, idealista/data), not escalation. This is
   a hard line in the design, not a preference: an acquisition pipeline whose
   uptime depends on evading a counterparty is not an asset, it is a liability
   with a schedule.
4. No authenticated areas, no paywalled content, no personal data beyond what
   the listing publishes.
5. Cache first. A re-run within the freshness window must generate zero
   upstream requests.

## Ops surface

Microservice, health endpoint, per source metrics: rows emitted, field
coverage, shape drift events, heal invocations, block state, last success.
Field coverage falling is the leading indicator of a DOM change, and it should
page before the row count does.

## Dedup is a separate graph

`listing_observation` to `listings_fact` is its own resolution graph, not part
of any scraper. Blocking on (postcode, rounded built_m2, rooms), then scoring
candidates on photo hash Hamming distance, geo distance, area tolerance, price
band and description shingles. Clusters carry `match_confidence`,
`match_method` and a version, because clusters merge and split as evidence
arrives and last month's aggregates must not silently rewrite themselves.

## Proving it, N greater than 1

The machine is validated when one runtime handles at least three sources with
genuinely different shapes: one bulk download, one JSON API, one server
rendered HTML crawl. Passing on three of the same shape proves nothing.

Recon comes first: for each priority 1 and 2 source, probe robots.txt, page
shape, presence of an internal JSON endpoint, and anti bot posture. Probe once,
record the answer on the contract, decide from the record. Never trial and
error against a live platform.
