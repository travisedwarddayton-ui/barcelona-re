# Process to complete Barcelona listings, current and past

Written 2026-07-28 after three rounds of react-and-patch. The work so far has
been trial and error: crawl, hit a ceiling, patch, hit an over-merge, patch.
That is not a process and it has no completion test. This defines one.

## The defect in how this has been run

There is no coverage measure. I know fotocasa CLAIMS 14,678 listings for
Barcelona and that I captured 7,315 unique, but only because I happened to
regex the number out of a payload. Nothing in the pipeline records what was
declared versus what was captured, so "are we done" is currently a feeling.

Every phase below therefore carries a measurable exit criterion, and the
keystone is a coverage table that makes completion decidable rather than
asserted. This is the same discipline that worked on the certificate registers:
ask the source how many rows exist, count what landed, assert equality.

## P0. Partition discovery

Portals cap pagination reach. Unpartitioned, fotocasa served 7,315 unique ads
against 14,678 declared, and habitaclia stops dead at 80. Splitting the query
space is the only way under the ceiling.

Per source, discover the partition values the site itself advertises.
fotocasa: 84 barri and district slugs, done. habitaclia and pisos: not done.

EXIT: for each source, the sum of per-partition declared totals is at least 95
percent of the city total the source reports. If a source cannot express a
partition space that reaches that, record it as structurally incomplete and
say so, rather than pretending a partial crawl is the inventory.

## P1. Coverage crawl, and the loop that closes it

Crawl partition by partition. For each, record what the source declares and
what we captured, into `listing_crawl_coverage`
(source, partition, transaction, declared, captured, pct, last_run).

Then the loop: re-crawl ONLY partitions below threshold. Not the whole city
again. A partition at 98 percent is done and re-crawling it is waste.

EXIT: at least 95 percent captured on at least 95 percent of partitions, and
every partition below that explicitly listed with a reason.

## P2. Image completion

The matcher runs on images. Geometry alone describes a market segment, not a
property: that is what produced a 66-member cluster on sardenya spanning 569k
to 770k. Every listing needs image hashes before resolution can be trusted.

EXIT: at least 90 percent of active adverts carry 3 or more image hashes.

## P3. Resolution, gated

Rebuild `listings_fact` and refuse to ship it unless the gates pass. Gates are
assertions in the build, not an inspection afterwards:

  - no cluster larger than MAX_CLUSTER without an image edge holding it
  - property_key unique (already asserted)
  - cross-source cluster count at or above the previously measured baseline;
    a large drop means the matcher regressed, as it did going from 302 to 12
  - a precision sample: N random multi-source clusters, verified by comparing
    photos, price and area, with the pass rate recorded

EXIT: gates green, precision sample at or above 95 percent.

## P4. Enrichment, which is what makes the table joinable

  - lat/lon to `codi_barri` by point in polygon against the districtes-barris
    geometry already on the cold tier. This is what lets `listings_fact` join
    `re_facts`, `re_transactions` and `re_hut` at the grain everything else uses.
  - cadastral_ref by resolving street + area + floor against
    `bcn_real_estate_energy_certificate` and `bcn_real_estate_certificate_occupancy`.
    Measured: street+m2+floor resolves 86.4 percent of units uniquely, so this
    is a real join, not a hope. It also brings the energy rating and the
    registered intent signal onto the listing.

EXIT: at least 90 percent of facts carry codi_barri; cadastral_ref populated
wherever the register match is unique, null where it is not, never guessed.

## P5. Time, which is two different problems

FORWARD is a cadence problem, not a code problem. The schema already supports
it: observations are grained on observed_at and the fact is an accumulating
snapshot. A daily crawl produces price trajectory and, when an advert stops
appearing, a delisting date. Nothing more needs building; it needs a cron and
elapsed days.

BACKWARD cannot be crawled, because portals delete delisted adverts. The only
public source is the Internet Archive: 1,360 idealista snapshots 2012 to 2026,
2,277 fotocasa, 1,486 habitaclia, 1,306 pisos. It returns 498 under load, so
this is a slow backfill with long sleeps, not a burst, and older snapshots need
their own contract versions because the page shapes have changed.

EXIT forward: 14 consecutive daily runs with delisting detection working.
EXIT backward: archive snapshots parsed into observations, tagged as archival
provenance so they are never confused with a live crawl.

⚠️ Neither yields a SELLING price. Verified on the live fotocasa detail payload:
reducedPrice exists, priceHistory / previousPrice / soldPrice do not. The close
must be modelled as last asking price minus a spread calibrated against the
aggregate realised series, and labelled an estimate.

## P6. Serving

Postcode x price per m2 x building type, plus the leading indicators: price
cuts, days on market, EPC registrations as pre-listing intent, HUT expiry as
dated forward supply.

## Order, and why

P0 then P1 first, because everything downstream inherits the coverage gap.
P2 before P3, because resolution without images produces confident nonsense.
P4 after P3, because enrichment of a wrong cluster is wasted work.
P5 runs continuously from the moment P1 is stable.
