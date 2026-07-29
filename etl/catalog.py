#!/usr/bin/env python3
"""The canonical data model, as a queryable catalog.

Two tables so a future session (or an agent mid-query) can read the MAP before
writing SQL:

  re_catalog          one row per CANONICAL entity across the four layers, with
                      its layer, grain, role, the lake table that implements it
                      (or null), a live row count, the question it answers, and
                      the gotchas. Entities that are NOT built yet appear too,
                      with status = gap, because naming the empty tables shows
                      the whole decision, not just the free-data parts.
  re_catalog_columns  one row per column of every implemented table: type
                      (introspected, cannot drift), plus curated is_key / fk_to /
                      note for the join keys and the columns that bite.

Structure is introspected from the live lake so it stays true; only the
semantics (grain, role, join edges, gotchas) are curated, because those are the
knowledge a fresh session would otherwise re-learn one failed query at a time.
"""
from __future__ import annotations

import datetime as dt
import pathlib
import sys

import lancedb
import pyarrow as pa

sys.path.insert(0, "/mnt/projects/Deathstar-Lakehouse")

LAKE = pathlib.Path("/mnt/projects/Deathstar-Lakehouse/lance/Bartholdi")

CAT = pa.schema([
    ("entity", pa.string()),
    ("layer", pa.string()),              # 0-source 1-fact 2-dimension 3-signal
    ("grain", pa.string()),
    ("role", pa.string()),
    ("implemented_by", pa.string()),     # lake table, or "" if a gap
    ("status", pa.string()),             # built | partial | gap
    ("rows", pa.int64()),
    ("answers", pa.string()),            # the requirement it serves
    ("gotchas", pa.string()),
    ("computed_at", pa.string()),
])
COLS = pa.schema([
    ("table_name", pa.string()),
    ("column_name", pa.string()),
    ("data_type", pa.string()),
    ("is_key", pa.string()),             # pk | fk | ""
    ("fk_to", pa.string()),              # table.column this joins to
    ("note", pa.string()),
    ("computed_at", pa.string()),
])

# The canonical model. layer/grain/role/answers/gotchas are the curated truth;
# rows is filled live. status: built = usable now, partial = exists but thin,
# gap = named on purpose, not yet in the lake.
MODEL = [
    # ---- layer 0: sources ----
    ("dim_source", "0-source", "one source", "provenance + Make-or-Buy ledger",
     "re_dim_source", "built", "list all the sources; what is free vs licensed", ""),
    # ---- layer 2: dimensions ----
    ("dim_geography", "2-dimension", "one geo node (any level)",
     "the ONE geography hierarchy: city>district>barri>section",
     "re_dim_geography", "built", "per zip / street / area; roll up and down via parent_geo_key",
     "postcode is NOT a level (does not nest); it is the re_postcode_barri BRIDGE"),
    ("dim_property", "2-dimension", "one physical asset", "the decision anchor",
     "re_property_barri", "partial",
     "the thing he buys/sells; barri FK done, full attributes still on listings_fact",
     "property_key NOT unique in listings_fact; cadastral_ref only ~10-16% resolvable"),
    ("dim_property_type", "2-dimension", "one type", "his scope filter",
     "", "gap", "residential + small office ONLY (he ruled out big office / data centre)", ""),
    ("dim_time", "2-dimension", "one period", "the evolution axis",
     "re_fact_price_series", "partial",
     "evolution of pricing; yearly for cadastre/income/asking, monthly for tx",
     "the year axis now exists but is RAGGED: asking 2009-2015, selling 2007-2011, "
     "rent 2007-2025, notarial 2021-2026. Almost nothing overlaps, so a single chart "
     "spanning them is four different measurements wearing one line"),
    # ---- layer 1: facts ----
    ("fact_listing", "1-fact", "property x source x sighting", "on-market observation",
     "listing_observation", "partial", "asking price / m2 / type, deduped across portals",
     "TWO POPULATIONS, and they must never be summed blind. Live crawl = one window, "
     "2026-07-28 on. Archival = idealista via the Internet Archive, crawl_run_id LIKE "
     "'archive:%', 2019-2024, page one of a relevance sort so a SAMPLE not a census. "
     "~6 sightings per advert, so count adverts not rows. listings_fact filters archival "
     "out of the current market on purpose"),
    ("fact_transaction", "1-fact", "barri x month x type", "realised demand",
     "re_transactions", "built", "notarial transaction counts; the demand signal",
     "~49% of monthly cells suppressed as '..' (small counts) -> nulls not zeros"),
    ("fact_intent", "1-fact", "property x cert x date", "the LEADING signal (differentiator)",
     "re_fact_intent_event", "built",
     "cedula + energy certs, legally pre-listing = who is about to sell/let",
     "resolves at BARRI not address (portals hide door number) - a wall, not TODO"),
    ("fact_rent", "1-fact", "barri x quarter", "yield input",
     "re_fact_price_series", "partial",
     "renting decision; INCASOL registered contract rents 2007-2025 are IN, SERPAVI "
     "legal cap is still out",
     "TWO RENT SERIES, and they must never be summed or divided into each other. "
     "(1) re_fact_price_series metric='rent_eur_month' is INCASOL registered CONTRACT "
     "rent, the legally meaningful figure under the rent cap, CITY grain only, one figure "
     "per year for all of Barcelona, so it cannot yield a per-barri or per-property "
     "number. (2) listing_observation transaction_type='rent_long' with an archive: "
     "crawl_run_id is 5,342 ASKING rents from the Internet Archive, and a portal asking "
     "rent is not lawful rent here (zona de mercat residencial tens: capped at the lower "
     "of the previous contract and the reference index). Worse for yield, the archival "
     "sale and rent surfaces peak in DIFFERENT years - sale 2022/2024, rent 2021 - so "
     "pairing them prices two markets that never coexisted. No asking yield from this."),
    ("fact_tenancy", "1-fact", "property x time", "the 'with tenants' state",
     "", "gap", "occupied?, lease, rent, tenant risk - CENTRAL to his decision",
     "first-party / licensed; essentially no free source at property grain"),
    ("fact_property_attr", "1-fact", "property", "intrinsic attributes",
     "listings_fact", "partial", "m2, rooms, type, age, cadastral value, energy rating", ""),
    # ---- layer 3: signals ----
    ("signal_barri_panel", "3-signal", "barri x year", "the analytical panel (evolution)",
     "re_fact_barri_signal", "built", "evolution of value, income, volume per barri 2015-2026",
     "cadastral value is FROZEN (~1%/8yr) - a RANK not a trajectory"),
    ("signal_demand_momentum", "3-signal", "barri", "where demand is moving",
     "re_barri_momentum", "built", "12m vs prior 12m transaction volume; the headline signal",
     "7 of 73 barris too thin to trend - marked, not guessed"),
    ("signal_intent_rate", "3-signal", "barri x year", "sell-intent rising/falling",
     "", "gap", "cedulas per barri per year, derivable from re_fact_intent_event",
     "cedula issuance dropped ~30% 2023->2024: VERIFY real cooling vs publication lag"),
    ("signal_tourist_pressure", "3-signal", "barri", "yield + regulatory risk",
     "re_barri_master", "built", "HUT licence density; Barcelona-specific driver", ""),
    ("signal_price_to_value", "3-signal", "postcode vs barri", "market heat",
     "", "gap", "asking / cadastral ratio (~6x citywide); derivable",
     "asking stays at POSTCODE, never allocate into barri (el Besos contamination)"),
    ("signal_avm_value", "3-signal", "one property", "what it should ask, and the gap",
     "re_avm_valuation", "built",
     "modelled asking price per property with a conformal 90% band; residual = ask vs "
     "its own expectation, which is the replacement for the peer-median discount",
     "ASKING price, never closing: no sale prices exist in this corpus. Structural "
     "discounts (okupado -49%, auction -51%, nuda propiedad -30%) are MODELLED, so a "
     "near-zero residual on them is correct, not a miss. 90% band median width is 86% "
     "of the estimate, so only ~2% of stock falls below its own band"),
    ("signal_yield", "3-signal", "barri", "the landlord decision",
     "", "gap", "gross yield = registered rent / price; blocked on fact_rent", ""),
    ("signal_price_series", "3-signal", "barri x year x metric", "evolution of pricing",
     "re_fact_price_series", "built",
     "the brief's FIRST clause. Asking EUR/m2 per barri 2009-2015 (idealista's own "
     "figures, published by the Ajuntament), the selling-side index 2007-2011, and "
     "INCASOL registered rent 2007-2025",
     "READ `unit`, NEVER infer it from the name: this table mixes EUR/m2, EUR total, an "
     "index and a percentage. Three of these series were originally mislabelled as euros "
     "when they are index values. codi_barri=0 means the whole city, not a barri. "
     "Coverage stops in 2015 on the asking side and there is no bridge to the live crawl"),
    ("agency_commentary", "0-source", "one article", "how the competition reads the market",
     "agency_commentary", "built",
     "agency-published market writing, harvested from the sitemap the agency advertises; "
     "the reasoning behind the stock, which no portal feed carries",
     "SOMEONE ELSE'S WRITING. Every row carries publisher, url and published_at because "
     "anything downstream quotes and links, never restates. Not a market measurement and "
     "must never be charted as one"),
    # ---- cross-cutting + named-but-empty (the value) ----
    ("bridge_postcode_barri", "2-dimension", "postcode x barri", "weighted M:N overlay",
     "re_postcode_barri", "built", "join listings (postcode) to barri analytics; use weights",
     "many-to-many (145/291 span >1 barri); needs postcode LIKE '08%' + min-points floor"),
    ("portfolio_holdings", "2-dimension", "his asset", "turns market intel into 'sell WHICH'",
     "", "gap", "buying AND selling; references his own holdings - the buyer-basket / September ask",
     "his first-party data; not free; the join key that personalises everything"),
    ("dim_driver", "2-dimension", "one factor", "'other elements that can impact'",
     "", "gap", "factors (transit, tourism, income, supply) -> outcomes; the association-rule layer", ""),
]


def main() -> None:
    db = lancedb.connect(LAKE)
    tbls = db.list_tables(); tbls = getattr(tbls, "tables", tbls)
    now = dt.datetime.now().astimezone().isoformat(timespec="seconds")

    def count(t):
        return db.open_table(t).count_rows() if t and t in tbls else 0

    cat_rows = [dict(
        entity=e, layer=l, grain=g, role=r, implemented_by=impl,
        status=st, rows=count(impl), answers=ans, gotchas=got, computed_at=now)
        for (e, l, g, r, impl, st, ans, got) in MODEL]

    # column-level: introspect every implemented table, merge curated notes
    KEYS = {
        ("re_dim_geography", "geo_key"): ("pk", "", "level:code, unique across levels"),
        ("re_dim_geography", "parent_geo_key"): ("fk", "re_dim_geography.geo_key", "roll up the hierarchy"),
        ("re_property_barri", "property_key"): ("fk", "listings_fact.property_key", "NOT unique in listings_fact"),
        ("re_property_barri", "codi_barri"): ("fk", "re_dim_geography.codi_barri", "barri assignment"),
        ("re_property_barri", "barri_confidence"): ("", "", "1.0 PiP > 0.85 gazetteer > 0.7 text > 0.4 postcode"),
        ("re_fact_barri_signal", "codi_barri"): ("fk", "re_dim_geography.codi_barri", ""),
        ("re_fact_barri_signal", "year"): ("fk", "", "quote 'any' if querying re_facts"),
        ("re_fact_intent_event", "codi_barri"): ("fk", "re_dim_geography.codi_barri", ""),
        ("re_fact_intent_event", "cert_type"): ("", "", "cedula | energy"),
        ("re_transactions", "codi_barri"): ("fk", "re_dim_geography.codi_barri", ""),
        ("re_transactions", "nombre"): ("", "", "null where source suppressed ('..'), NOT zero"),
        ("re_facts", "seccio_censal"): ("", "", "use (codi_barri, seccio_censal) composite - alone is only 181 distinct"),
        ("re_postcode_barri", "share_of_postcode"): ("", "", "allocate a postcode metric by THIS weight"),
    }
    col_rows = []
    for t in sorted(set(m[4] for m in MODEL if m[4] and m[4] in tbls)):
        for f in db.open_table(t).schema:
            k, fk, note = KEYS.get((t, f.name), ("", "", ""))
            col_rows.append(dict(table_name=t, column_name=f.name, data_type=str(f.type),
                                 is_key=k, fk_to=fk, note=note, computed_at=now))

    for name, schema, rows, key in [("re_catalog", CAT, cat_rows, "entity"),
                                    ("re_catalog_columns", COLS, col_rows, None)]:
        if name == "re_catalog_columns":
            # composite natural key
            for r in rows:
                r["_k"] = r["table_name"] + "." + r["column_name"]
            schema = pa.schema(list(COLS) + [pa.field("_k", pa.string())])
            key = "_k"
        tbl = db.open_table(name) if name in tbls else db.create_table(name, schema=schema)
        (tbl.merge_insert(key).when_matched_update_all()
            .when_not_matched_insert_all().execute(rows))
        print(f"{name}: {tbl.count_rows()} rows")


if __name__ == "__main__":
    main()
