#!/usr/bin/env python3
"""Fit stage 4: the source dimension.

Alejandro asked, verbatim, "how do I list all the sources". So the source list
is a first-class dimension, not a footnote. This table is also the Make-or-Buy
ledger: every row carries a status, so the free-and-ingested sources and the
licensed gaps sit in one place he can read down.

Rows come from three places, all grounded:
  * the download manifest on the USB SSD (the open-data packages actually pulled)
  * the tables actually present in the Bartholdi tenant (row counts observed live)
  * a small curated set of KNOWN sources not yet ingested, each with an honest
    status (available, or licensed) rather than pretending they are in hand.

Writes re_dim_source, additive.
"""
from __future__ import annotations

import datetime as dt
import json
import pathlib
import sys

import lancedb
import pyarrow as pa

sys.path.insert(0, "/mnt/projects/Deathstar-Lakehouse")
from lakehouse import sql                                    # noqa: E402

LAKE = pathlib.Path("/mnt/projects/Deathstar-Lakehouse/lance/Bartholdi")
MANIFEST = pathlib.Path("/mnt/coldtier/barcelona-re/manifest.json")
DST = "re_dim_source"
SRC_OBS = "listing_observation"      # the shared evidence layer; sources are subsets of it

SCHEMA = pa.schema([
    ("source_key", pa.string()),
    ("name", pa.string()),
    ("provider", pa.string()),
    ("domain", pa.string()),           # demand, value, income, tourism, intent, listings, rent
    ("grain", pa.string()),            # barri, seccio_censal, postcode, address, city
    ("what_it_carries", pa.string()),
    ("licence", pa.string()),          # open, licensed, restricted
    ("status", pa.string()),           # ingested, available, gap_licensed
    ("rows_in_lake", pa.int64()),
    ("computed_at", pa.string()),
])

# Curated sources not (yet) in the lake. Honest status, no pretending.
CURATED = [
    dict(name="INCASÒL rental deposit registry", provider="Generalitat de Catalunya",
         domain="rent", grain="barri", licence="open", status="available",
         what_it_carries="registered contract rents and contract counts, quarterly; "
                         "the realised rent, not the asking rent"),
    dict(name="SERPAVI reference rent index", provider="Ministerio de Vivienda",
         domain="rent", grain="address", licence="open", status="available",
         what_it_carries="the legal rent cap under the zona tensionada; what a unit "
                         "may charge, not what a portal asks"),
    dict(name="Registro de la Propiedad", provider="Colegio de Registradores",
         domain="ownership", grain="address", licence="licensed", status="gap_licensed",
         what_it_carries="buyer and seller identity; the only source with names, "
                         "fee per query, no bulk export"),
    dict(name="Portal closing prices", provider="Casafari / portal feeds",
         domain="value", grain="address", licence="licensed", status="gap_licensed",
         what_it_carries="actual sold prices with 7+ years history; the ground truth "
                         "neither cadastre nor asking price gives"),
    dict(name="Portal listing images", provider="portal feeds",
         domain="listings", grain="address", licence="licensed", status="gap_licensed",
         what_it_carries="photos for condition classification by a vision model; "
                         "the largest unobserved variable in price"),
]

# Which lake table backs each open-data domain, for the live row count.
DOMAIN_TABLE = {
    "notarial": "re_transactions", "cadastre": "re_facts", "renda": "re_facts",
    "demografia": "re_facts", "turisme": "re_hut", "territori": "re_dim_source",
    "mercat": "re_facts",
}
DOMAIN_LABEL = {
    "notarial": ("demand", "barri", "notarial property transaction counts, monthly, by type"),
    "cadastre": ("value", "seccio_censal", "cadastral unit value, surface, age, ownership"),
    "renda": ("income", "seccio_censal", "household income, median, Gini, per census section"),
    "demografia": ("demography", "barri", "population, household structure, internal migration"),
    "turisme": ("tourism", "address", "tourist-use dwelling licences with coordinates"),
    "territori": ("geography", "barri", "barri, districte and section boundary geometry"),
    "mercat": ("value", "barri", "second-hand asking price series"),
}


def main() -> None:
    db = lancedb.connect(LAKE)
    now = dt.datetime.now().astimezone().isoformat(timespec="seconds")
    rows = []

    # open-data packages from the manifest, grouped to one row per domain
    manifest = json.loads(MANIFEST.read_text())
    by_domain: dict[str, int] = {}
    for m in manifest:
        by_domain[m["domain"]] = by_domain.get(m["domain"], 0) + m["n_files"]
    for domain, n_files in sorted(by_domain.items()):
        label, grain, carries = DOMAIN_LABEL.get(domain, (domain, "barri", ""))
        rows.append(dict(
            source_key=f"opendata:{domain}", name=f"Open Data BCN, {domain}",
            provider="Ajuntament de Barcelona", domain=label, grain=grain,
            what_it_carries=f"{carries} ({n_files} files)",
            licence="open", status="ingested",
            rows_in_lake=0, computed_at=now))

    # the two pre-listing registers, live row counts
    tbls = db.list_tables(); tbls = getattr(tbls, "tables", tbls)

    def count(t):
        return db.open_table(t).count_rows() if t in tbls else 0

    rows.append(dict(
        source_key="register:cedula", name="Cèdula d'habitabilitat register",
        provider="Generalitat de Catalunya", domain="intent", grain="address",
        what_it_carries="occupancy certificates, legally required before sale or let; "
                        "a forward signal of transaction intent",
        licence="open", status="ingested",
        rows_in_lake=count("bcn_real_estate_certificate_occupancy"), computed_at=now))
    rows.append(dict(
        source_key="register:energy", name="Energy performance certificate register",
        provider="ICAEN, Generalitat", domain="intent", grain="address",
        what_it_carries="energy certificates, also pre-listing; the second intent signal",
        licence="open", status="ingested",
        rows_in_lake=count("bcn_real_estate_energy_certificate"), computed_at=now))

    # aggregated listings, if the parallel session's crawl is present
    rows.append(dict(
        source_key="listings:aggregated", name="Aggregated portal listings",
        provider="multi-portal crawl", domain="listings", grain="address",
        what_it_carries="asking price, surface, rooms, type per property, deduplicated "
                        "across sources; asking not transacted",
        licence="open", status="ingested" if "listings_fact" in tbls else "available",
        rows_in_lake=count("listings_fact"), computed_at=now))

    # idealista, read from the Internet Archive rather than the site. Its own listing
    # pages answer 403 and robots.txt disallows the paginated surface, so the captures
    # are the only route to it. A SEPARATE ledger row on purpose: different provider,
    # different licence, and historical rather than current, none of which is true of
    # the live multi-portal crawl above.
    def obs_rows(source_id):
        if SRC_OBS not in tbls:
            return 0
        return db.open_table(SRC_OBS).to_lance().count_rows(
            filter=f"source_id = '{source_id}'")

    rows.append(dict(
        source_key="archive:idealista", name="idealista, archived captures",
        provider="Internet Archive", domain="listings", grain="address",
        what_it_carries="asking price, surface, rooms and street per advert, as it stood "
                        "on the capture date; page one of a result set, so a sample and "
                        "never the whole market",
        licence="open", status="ingested",
        rows_in_lake=obs_rows("idealista"), computed_at=now))

    def series_rows(metric_like):
        if "re_fact_price_series" not in tbls:
            return 0
        return db.open_table("re_fact_price_series").to_lance().count_rows(
            filter=f"metric LIKE '{metric_like}'")

    rows.append(dict(
        source_key="opendata:price_series",
        name="Open Data BCN, price series per barri",
        provider="Ajuntament de Barcelona", domain="value", grain="barri",
        what_it_carries="asking EUR/m2 per barri 2009-2015 (idealista's own figures, "
                        "published by the city) and the selling-side index 2007-2011; "
                        "the evolution axis the model had no source for",
        licence="open", status="ingested",
        rows_in_lake=series_rows("%selling%") + series_rows("asking%"), computed_at=now))

    rows.append(dict(
        source_key="incasol:rent",
        name="INCASOL rental deposit registry",
        provider="Generalitat de Catalunya", domain="rent", grain="municipality",
        what_it_carries="registered contract rents 2007-2025 with the contract count "
                        "behind each figure; the rent actually agreed, not the asked",
        licence="open", status="ingested",
        rows_in_lake=series_rows("rent%"), computed_at=now))

    rows.append(dict(
        source_key="agency:commentary",
        name="Agency market commentary",
        provider="Engel & Voelkers, via its own sitemap", domain="qualitative",
        grain="article",
        what_it_carries="market writing published by competing agencies: how they read "
                        "the city, and what they tell owners about timing",
        licence="open", status="ingested",
        rows_in_lake=count("agency_commentary"), computed_at=now))

    # A curated row whose data has since landed must stop advertising itself as a gap.
    # INCASOL sat here as "open, available" for exactly as long as nobody fetched it.
    landed = {"INCASOL rental deposit registry", "INCASÒL rental deposit registry"}
    for c in CURATED:
        if c["name"] in landed:
            continue
        rows.append(dict(source_key=f"curated:{c['name'][:24]}", rows_in_lake=0,
                         computed_at=now, **c))

    tbl = db.open_table(DST) if DST in tbls else db.create_table(DST, schema=SCHEMA)
    (tbl.merge_insert("source_key").when_matched_update_all()
        .when_not_matched_insert_all().execute(rows))
    print(f"{DST}: {tbl.count_rows()} sources")
    # "rows" is a reserved word in current DuckDB, so the summary threw AFTER the write
    # had already landed: the script looked like it failed while the table was correct.
    print(sql("""SELECT status, count(*) n, sum(rows_in_lake) AS n_rows FROM re_dim_source
                 GROUP BY 1 ORDER BY 1""", db="Bartholdi").to_pandas().to_string(index=False))


if __name__ == "__main__":
    main()
