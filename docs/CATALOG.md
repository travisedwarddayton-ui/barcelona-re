# Barcelona real estate: what we hold

Catalogued 2026-07-28. Everything below was counted off the live tenant and the
live filesystem on that date, not recalled.

Single lakehouse, single tenant: `Deathstar-Lakehouse` / **Bartholdi**.
Storage `/mnt/projects/Deathstar-Lakehouse/lance/Bartholdi/`, SQL through
`lakehouse.py Bartholdi "SELECT ..."`.

## Tables, 2.5M rows across 13

### Pre listing intent, loaded and verified 100 percent complete

| table | rows | cols | size | what it is |
|---|---|---|---|---|
| `bcn_real_estate_certificate_occupancy` | 739,208 | 35 | 116M | Cèdula d'habitabilitat, Dades Obertes de Catalunya `3pqu-s3ga`. Unit level address, cadastral ref, lat/lon, `estat_cedula` lifecycle (11,781 En tramitació), data_solicitud / data_resolucio / data_fi_vigencia. Source refreshed 2026-06-02, so it runs about 8 weeks behind. |
| `bcn_real_estate_energy_certificate` | 294,257 | 72 | 87M | Certificat d'eficiència energètica, `j6ii-t3w2`. An EPC must be registered BEFORE a property may be advertised, and `_intent` normalises the source picklist to sale 117,058 / rent 134,064 / other 43,135. Source refreshed 2026-07-27, entries to 2026-07-24. This is the freshest leading signal we hold. |

Both carry `_municipi_match` because the two datasets disagree on what counts as
Barcelona. The cèdules are clean (all 739,208 match name AND INE 08019); the EPC
is not (294,073 both, 117 name only, 67 code only). The union is stored.

### Open Data BCN corpus

| table | rows | cols | size | what it is |
|---|---|---|---|---|
| `re_facts` | 1,446,829 | 14 | 82M | Tidy long facts across cadastre, notarial, renda, turisme, demografia. Seccio censal and barri grain. |
| `re_transactions` | 13,721 | 14 | 308K | Notarial compravendes by barri, month and typology. |
| `re_hut` | 10,621 | 13 | 532K | Tourist use dwellings, one row per licence, with coordinates. The ~10k units returning to long term stock by 2028. |
| `re_barri_master` | 73 | 21 | 56K | Per barri master. |
| `re_barri_profile` | 73 | 13 | 664K | Per barri profile. |
| `re_barri_momentum` | 73 | 15 | 52K | Per barri momentum. |

### Scraped listings

| table | rows | cols | size | what it is |
|---|---|---|---|---|
| `listing_observation` | 188 | 51 | 6.3M | Landing layer, immutable, grain (source, source_listing_id, observed_at). 629 image thumbnails stored inline plus dHash and sha256. fotocasa 93, pisos 63, habitaclia 32. |

⚠️ DuckDB cannot read the `images` column (`large_binary` breaks Substrait).
Project it out when querying.

### Client engagement

| table | rows | cols | size | what it is |
|---|---|---|---|---|
| `conversations` | 63 | 25 | 4.4M | Email, WhatsApp and the voice memo, with 4096d vectors. |
| `documents` | 3 | 13 | 4.4M | Deck page and screenshots with image blobs. |
| `whatsapp_live` | 70 | 10 | 164K | Live WhatsApp tap. |
| `meta` | 2 | 10 | 68K | Embedding provenance. |

## Code

    agents/            one LangGraph runtime, ~44KB
      graph.py         plan, fetch, detect_shape, heal, normalise, emit
      contract.py      source contract model, the unit of work
      extract.py       readers: attr, css, regex, link_regex, json, json_kv, json_list
      fetch.py         token bucket, disk cache, circuit breaker, split page/image budgets
      normalise.py     units, street normalisation, block key
      images.py        thumbnail, dHash, sha256
      heal.py          selector re derivation via LOCAL qwen3-30b on :8000
      run.py           CLI, --dry-run validates a contract without writing
      schema.py        listing_observation schema

    contracts/         fotocasa.json, habitaclia.json, pisos.json
    etl/               discover, download, ingest, bcn_certificates, bcn_transactions,
                       re_barri_{master,profile,momentum}, listing_sources
    docs/              scraper_agent_design.md, CATALOG.md

`etl/listing_sources.py` holds a 79 source manifest with live URL resolution.
Written, never run, no table created.

## Off warehouse artefacts

    /mnt/coldtier/barcelona-re/raw        30M   Open Data BCN CSVs
    /mnt/coldtier/barcelona-re/cache      43M   fetched pages and image bytes
    /mnt/coldtier/barcelona-re/manifest.json    204K
    ~/clients/bartholdi-barcelona-re/           voice memo, transcript, brief.html,
                                                16 page PDF, source map, actions ics

## Acquisition status, measured

| source | plain requests | status |
|---|---|---|
| fotocasa | 200 | live, `json_script` contract, 100 percent field coverage |
| habitaclia | 200 | live, `html_crawl` on data-* attributes, 97 percent |
| pisos.com | 200 | live, `html_crawl` on BEM classes, 100 percent |
| idealista | **403** | listing and press room refuse; `/news/` serves. Listing level needs the official API or a licensed feed |
| yaencontre | **403** | refused on first request |

## What is proven

Cross portal duplicate detection works on street + m2. Verified pairs carrying
identical price, area and rooms on both fotocasa and habitaclia: pelai 70m2
500,000 EUR; lepant 64m2 399,000 EUR; viladomat 97m2 593,000 EUR; rocafort 83m2
535,000 EUR. Floor must NOT be in the blocking key because habitaclia does not
publish it.

Listing history arrives backdated from fotocasa on the first crawl: average 206
days on market, max 832, and 24 of 93 already flagged price reduced.

## What does not exist yet

`listings_fact`. The resolution graph from `listing_observation` to a
deduplicated one row per listing is designed and not built.

No repeat crawl has run, so no delisting or price trajectory has accumulated yet.
The schema supports it; only elapsed time is missing.
