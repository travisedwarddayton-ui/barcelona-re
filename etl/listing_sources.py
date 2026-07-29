#!/usr/bin/env python3
"""Stage 0: the universe of Barcelona real-estate LISTING sources.

Writes `real_estate_listings_source` into the Bartholdi tenant. One row per
site that actually carries property listings for Barcelona: portals,
aggregators, rental and room platforms, short-stay, prime and international,
new build, commercial, bank-owned and auction, agency and MLS, plus the
commercial vendors that resell aggregated listings.

Deliberately EXCLUDED, because they publish statistics and not listings, and
they already have a home in `re_facts` / `re_transactions` / `re_hut`:
INE, Registradores, Notariado, Catastro, INCASOL, SERPAVI, O-HB, Idescat,
Open Data BCN, Banco de Espana, AEAT. A listings table that also held those
would answer neither question cleanly.

Every row carries its own evidence grade rather than an implied one:

  count_evidence = verified_live_page   a count read off the live page, dated
                 = reported_search      a count seen in a search result snippet
                 = none                 no count claimed

and every URL is resolved live at build time into `url_status`, so a re-run is
also a link-rot check. Nothing here is asserted from memory.

Idempotent: merge_insert on `source_id`. Re-running converges.

    /mnt/projects/Deathstar-Lakehouse/.venv/bin/python etl/listing_sources.py
    ... --no-check    skip the HTTP resolution pass
"""
from __future__ import annotations

import argparse
import concurrent.futures as cf
import datetime as dt
import pathlib
import ssl
import urllib.error
import urllib.request

import lancedb
import pyarrow as pa

LAKE = pathlib.Path("/mnt/projects/Deathstar-Lakehouse/lance/Bartholdi")
TABLE = "real_estate_listings_source"
RESEARCH_DATE = "2026-07-28"

SCHEMA = pa.schema([
    ("source_id", pa.string()),           # PK, slug
    ("name", pa.string()),
    ("url", pa.string()),
    ("source_class", pa.string()),        # portal_generalist | aggregator | rental_platform |
                                          # rooms | short_stay | prime_international | new_build |
                                          # developer | commercial | reo_distressed | auction |
                                          # agency | mls | data_vendor | classifieds | social
    ("segments", pa.string()),            # sale,rent,room,short_stay,new_build,commercial
    ("property_types", pa.string()),      # residential,offices,retail,land
    ("geo_scope", pa.string()),           # barcelona | catalonia | spain | international
    ("bcn_depth", pa.string()),           # high | medium | low | unknown
    ("bcn_listings", pa.int64()),         # -1 when not measured
    ("bcn_listings_basis", pa.string()),
    ("bcn_listings_asof", pa.string()),
    ("count_evidence", pa.string()),      # verified_live_page | reported_search | none
    ("owner_group", pa.string()),
    ("has_api", pa.bool_()),
    ("access_route", pa.string()),        # paid_data_product | licensed_aggregator |
                                          # partner_feed | public_web | public_download | none_known
    ("scraping_tos", pa.string()),        # prohibited | unclear | permitted | n_a
    ("signal_type", pa.string()),         # asking_price_supply | realised_rent | demand_leading |
                                          # str_yield | discount_to_appraisal | pipeline_supply |
                                          # foreign_demand | commercial_market
    ("ingest_priority", pa.int32()),      # 1 core | 2 secondary | 3 optional
    ("url_status", pa.string()),          # live HTTP resolution at build time
    ("url_checked_at", pa.string()),
    ("notes", pa.string()),
    ("source_ref", pa.string()),          # where the claim in `notes` came from
    ("ingested_at", pa.string()),
])

D = dict  # keeps the manifest below readable


def S(source_id, name, url, source_class, segments, property_types, geo_scope,
      bcn_depth="unknown", bcn_listings=-1, bcn_listings_basis="", bcn_listings_asof="",
      count_evidence="none", owner_group="", has_api=False, access_route="public_web",
      scraping_tos="unclear", signal_type="asking_price_supply", ingest_priority=3,
      notes="", source_ref=""):
    return D(source_id=source_id, name=name, url=url, source_class=source_class,
             segments=segments, property_types=property_types, geo_scope=geo_scope,
             bcn_depth=bcn_depth, bcn_listings=bcn_listings,
             bcn_listings_basis=bcn_listings_basis, bcn_listings_asof=bcn_listings_asof,
             count_evidence=count_evidence, owner_group=owner_group, has_api=has_api,
             access_route=access_route, scraping_tos=scraping_tos, signal_type=signal_type,
             ingest_priority=ingest_priority, notes=notes, source_ref=source_ref)


SOURCES = [
    # ---------- generalist portals: the asking-price and supply spine ----------
    S("idealista", "idealista", "https://www.idealista.com/", "portal_generalist",
      "sale,rent,room,commercial,new_build", "residential,offices,retail,land", "spain",
      "high", 13006, "homes for sale, Barcelona city", "2026-07", "reported_search",
      "idealista SA, EQT is a minority shareholder", True, "paid_data_product", "prohibited",
      "asking_price_supply", 1,
      "Market leader by listings and traffic and the only source the client named. "
      "Lists 2,811 agencies in Barcelona city. Sells market analytics as idealista/data "
      "and publishes a monthly price index through idealista/news. Also runs the offices "
      "and premises vertical, which matters because the client buys small offices.",
      "https://www.idealista.com/en/venta-viviendas/barcelona-barcelona/"),

    S("fotocasa", "Fotocasa", "https://www.fotocasa.es/", "portal_generalist",
      "sale,rent,new_build,commercial", "residential,offices,retail", "spain",
      "high", 14907, "houses and flats for sale, Barcelona capital", RESEARCH_DATE,
      "verified_live_page", "Adevinta Spain, sold to EQT, onward sale to Scout24 agreed",
      False, "partner_feed", "prohibited", "asking_price_supply", 1,
      "Count read off the live listing page on 2026-07-28. Publishes Fotocasa Research "
      "indices. Ownership is mid-transaction: EQT agreed to buy Adevinta Spain in July 2025 "
      "and Scout24 agreed to acquire Fotocasa and Habitaclia for 153 million euros on "
      "2025-09-19, conditional on that deal completing.",
      "https://www.onlinemarketplaces.com/articles/scout24-acquires-fotocasa-and-habitaclia-for-e153m/"),

    S("habitaclia", "Habitaclia", "https://www.habitaclia.com/", "portal_generalist",
      "sale,rent,new_build,commercial", "residential,offices,retail", "catalonia",
      "high", 14665, "homes for sale, Barcelona city", RESEARCH_DATE,
      "verified_live_page", "Adevinta Spain, sold to EQT, onward sale to Scout24 agreed",
      False, "partner_feed", "prohibited", "asking_price_supply", 1,
      "Count read off the live listing page on 2026-07-28. Headquartered in Barcelona and "
      "the reference portal for Catalonia and the Balearics, so it carries local stock the "
      "national portals thin out. 54 new-build developments listed for Barcelona.",
      "https://www.habitaclia.com/viviendas-barcelona.htm"),

    S("pisos_com", "pisos.com", "https://www.pisos.com/", "portal_generalist",
      "sale,rent,new_build,commercial", "residential,offices,retail", "spain",
      "medium", -1, "", "", "none", "Habitatsoft SL, Vocento group", False,
      "public_web", "prohibited", "asking_price_supply", 2,
      "Third national tier. Blocked automated fetch from this box on 2026-07-28, so no "
      "count was taken rather than one being assumed.",
      "https://rocketreach.co/pisoscom-habitatsoft-sl-grupo-vocento-profile_b5cf2ce6f42e09cf"),

    S("yaencontre", "yaencontre", "https://www.yaencontre.com/", "portal_generalist",
      "sale,rent,new_build", "residential", "spain",
      "medium", 12599, "flats for sale, Barcelona city (33,481 province)", "2026-07",
      "reported_search", "", False, "public_web", "unclear", "asking_price_supply", 2,
      "Claims over 800,000 listings nationally. Province figure 33,481 flats plus 13,735 houses.",
      "https://www.yaencontre.com/venta/pisos/barcelona"),

    S("kasaz", "Kasaz", "https://www.kasaz.com/", "portal_generalist",
      "sale,rent", "residential", "barcelona",
      "high", -1, "", "", "none", "", False, "public_web", "unclear",
      "asking_price_supply", 2,
      "Born in Barcelona in 2017 and Barcelona focused by design. Its differentiator is "
      "deduplication: one property appears once rather than once per listing agency, which "
      "is the single hardest problem in multi-portal ingest. TLS chain verification failed "
      "from this box on 2026-07-28, so availability is recorded as unconfirmed.",
      "https://www.alimarket.es/construccion/noticia/256458/kasaz--nuevo-portal-inmobiliario-de-barcelona"),

    S("indomio_es", "Indomio", "https://www.indomio.es/", "portal_generalist",
      "sale,rent", "residential,commercial", "international",
      "medium", -1, "", "", "none", "Indomio group", False, "public_web", "unclear",
      "foreign_demand", 3,
      "International-facing, free publication, services in 13 languages. Useful as a "
      "foreign-buyer reach proxy rather than for inventory depth.",
      "https://www.indomio.com/"),

    S("tucasa", "tucasa.com", "https://www.tucasa.com/", "portal_generalist",
      "sale,rent", "residential", "spain", "low", -1, "", "", "none", "", False,
      "public_web", "unclear", "asking_price_supply", 3,
      "Second-tier national portal. Included for completeness, not depth.", ""),

    S("enalquiler", "enalquiler", "https://www.enalquiler.com/", "portal_generalist",
      "rent", "residential", "spain", "low", -1, "", "", "none", "", False,
      "public_web", "unclear", "asking_price_supply", 3,
      "Rental-only national portal.", ""),

    S("milanuncios", "Milanuncios", "https://www.milanuncios.com/", "classifieds",
      "sale,rent,room", "residential", "spain", "medium", -1, "", "", "none",
      "Adevinta Spain, sold to EQT", False, "public_web", "prohibited",
      "demand_leading", 2,
      "Classifieds, not a portal. Carries private sellers and private landlords who never "
      "pay for a portal listing, so it sees a slice of supply the tier-one portals cannot.",
      "https://eqtgroup.com/news/eqt-to-acquire-adevintas-spanish-online-classifieds-businesses-2025-07-21"),

    S("wallapop", "Wallapop", "https://es.wallapop.com/", "classifieds",
      "sale,rent,room", "residential", "spain", "low", -1, "", "", "none", "", False,
      "public_web", "prohibited", "demand_leading", 3,
      "General classifieds with a property category. Private supply only. Thin and noisy.", ""),

    S("facebook_marketplace", "Facebook Marketplace and Barcelona flat groups",
      "https://www.facebook.com/marketplace/", "social",
      "rent,room", "residential", "barcelona", "medium", -1, "", "", "none", "Meta", False,
      "none_known", "prohibited", "demand_leading", 3,
      "Not a portal, but groups such as Pisos en Barcelona surface private-landlord rentals "
      "that never reach any portal. No lawful automated route, so treat as qualitative only.",
      "https://www.comingtospain.com/blog/find-apartment-barcelona"),

    # ---------- aggregators: mostly rebroadcast of the above ----------
    S("trovit", "Trovit", "https://casas.trovit.es/", "aggregator",
      "sale,rent", "residential,commercial", "international", "medium", -1, "", "", "none",
      "Lifull Connect", False, "public_web", "unclear", "asking_price_supply", 3,
      "Lifull Connect aggregator. Rebroadcasts tier-one supply, so ingesting it adds "
      "duplicate rows rather than new signal. Only real use is cross-portal dedup testing.",
      "https://es.wikipedia.org/wiki/Lifull_Connect"),
    S("mitula", "Mitula", "https://casas.mitula.es/", "aggregator",
      "sale,rent", "residential", "international", "medium", -1, "", "", "none",
      "Lifull Connect", False, "public_web", "unclear", "asking_price_supply", 3,
      "Lifull Connect aggregator.", "https://es.wikipedia.org/wiki/Lifull_Connect"),
    S("nestoria", "Nestoria", "https://www.nestoria.es/", "aggregator",
      "sale,rent", "residential", "international", "medium", -1, "", "", "none",
      "Lifull Connect", False, "public_web", "unclear", "asking_price_supply", 3,
      "Lifull Connect aggregator.", "https://es.wikipedia.org/wiki/Lifull_Connect"),
    S("nuroa", "Nuroa", "https://www.nuroa.es/", "aggregator",
      "sale,rent", "residential", "international", "medium", -1, "", "", "none",
      "Lifull Connect", False, "public_web", "unclear", "asking_price_supply", 3,
      "Lifull Connect aggregator.", "https://es.wikipedia.org/wiki/Lifull_Connect"),
    S("globaliza", "Globaliza", "https://www.globaliza.com/", "aggregator",
      "sale,rent", "residential", "spain", "medium", -1, "", "", "none",
      "Lifull Connect", False, "public_web", "unclear", "asking_price_supply", 3,
      "Lifull Connect property portal for Spain.", "https://es.wikipedia.org/wiki/Lifull_Connect"),
    S("properstar", "Properstar", "https://www.properstar.com/", "aggregator",
      "sale,rent", "residential", "international", "low", -1, "", "", "none", "", False,
      "public_web", "unclear", "foreign_demand", 3,
      "Pulls from localised databases with automatic currency and metric conversion. "
      "International buyer traffic proxy.",
      "https://one-place.com/news/best-sites-search-property-across-europe-2026"),
    S("homesgofast", "Homes Go Fast", "https://homesgofast.com/", "aggregator",
      "sale", "residential", "international", "low", -1, "", "", "none", "", False,
      "public_web", "unclear", "foreign_demand", 3,
      "International overseas-property aggregator.", ""),

    # ---------- rental, rooms and mid term: the leading demand signal ----------
    S("badi", "Badi", "https://badi.com/", "rooms",
      "room", "residential", "international", "high", -1, "", "", "none", "", False,
      "public_web", "unclear", "demand_leading", 2,
      "Rooms and flatsharing, with pricing by city and neighbourhood. Barcelona founded. "
      "Room prices in shared flats quoted at 400 to 750 euros per month depending on "
      "neighbourhood. Rooms reprice faster than whole units, so this leads the rental market.",
      "https://www.propdatos.es/"),
    S("spotahome", "Spotahome", "https://www.spotahome.com/", "rental_platform",
      "rent,room", "residential", "international", "high", -1, "", "", "none", "", False,
      "public_web", "unclear", "demand_leading", 2,
      "Verified mid to long term, booked remotely without a viewing. Heavily international, "
      "so its booking flow is close to a direct read on inbound demand.",
      "https://gogoespana.com/en/blog/best-websites-to-find-housing-in-barcelona/"),
    S("housinganywhere", "HousingAnywhere", "https://housinganywhere.com/", "rental_platform",
      "rent,room", "residential", "international", "high", -1, "", "", "none", "", False,
      "public_web", "unclear", "demand_leading", 2,
      "Amsterdam based. Students, interns and relocations, landlords ID verified.",
      "https://gogoespana.com/en/blog/best-websites-to-find-housing-in-barcelona/"),
    S("uniplaces", "Uniplaces", "https://www.uniplaces.com/", "rental_platform",
      "rent,room", "residential", "international", "medium", -1, "", "", "none", "", False,
      "public_web", "unclear", "demand_leading", 3,
      "Student focused, assisted booking.",
      "https://www.uniplaces.com/city-explorer/best-websites-to-find-student-accommodation-in-barcelona-2026-guide/"),
    S("flatio", "Flatio", "https://www.flatio.com/", "rental_platform",
      "rent", "residential", "international", "medium", -1, "", "", "none", "", False,
      "public_web", "unclear", "demand_leading", 3,
      "Mid-term furnished, digital nomads. Note that seasonal lettings with residential use "
      "were pulled inside the Catalan rent cap, which changes this segment's economics.",
      "https://getprio.io/blog/best-websites-find-apartment-barcelona/"),
    S("ukio", "Ukio", "https://ukio.com/", "rental_platform",
      "rent", "residential", "international", "medium", -1, "", "", "none", "", False,
      "public_web", "unclear", "demand_leading", 3,
      "Monthly furnished flats across Europe, Barcelona founded.", "https://ukio.com/"),
    S("homelike", "Homelike", "https://www.thehomelike.com/", "rental_platform",
      "rent", "residential", "international", "low", -1, "", "", "none", "", False,
      "public_web", "unclear", "demand_leading", 3,
      "Corporate and relocation mid-term lettings.", ""),
    S("nestpick", "Nestpick", "https://www.nestpick.com/", "aggregator",
      "rent,room", "residential", "international", "low", -1, "", "", "none", "", False,
      "public_web", "unclear", "demand_leading", 3,
      "Aggregates furnished mid-term listings from other platforms.", ""),

    # ---------- short stay: yield now, and the 2028 supply cliff ----------
    S("airbnb", "Airbnb", "https://www.airbnb.es/", "short_stay",
      "short_stay", "residential", "international", "high", -1, "", "", "none", "Airbnb Inc",
      False, "public_web", "prohibited", "str_yield", 2,
      "Over 300,000 active listings nationally per the PropDatos directory. In Barcelona the "
      "binding fact is regulatory, not commercial: see the airdna row.",
      "https://www.propdatos.es/"),
    S("booking_com", "Booking.com", "https://www.booking.com/", "short_stay",
      "short_stay", "residential", "international", "high", -1, "", "", "none",
      "Booking Holdings", False, "public_web", "prohibited", "str_yield", 3,
      "Second short-stay channel, counted inside the AirDNA Barcelona total.", ""),
    S("vrbo", "Vrbo", "https://www.vrbo.com/", "short_stay",
      "short_stay", "residential", "international", "medium", -1, "", "", "none",
      "Expedia Group", False, "public_web", "prohibited", "str_yield", 3,
      "Third short-stay channel, counted inside the AirDNA Barcelona total.", ""),
    S("airdna", "AirDNA", "https://www.airdna.co/", "data_vendor",
      "short_stay", "residential", "international", "high", 26594,
      "active Airbnb, Vrbo and Booking listings, Barcelona", "2026", "reported_search",
      "", True, "paid_data_product", "n_a", "str_yield", 1,
      "Barcelona: 26,594 active listings, 66 percent occupancy, 189 dollars ADR. Pair with "
      "the HUT register in re_hut. No new tourist licence has been issued in Barcelona since "
      "2014 and all roughly 10,101 HUT licences expire by late 2028, upheld by the "
      "Constitutional Court in March 2025, after which nothing under 31 days is legal "
      "citywide. That is around 10,000 units returning to long-term stock on a known date, "
      "mappable by barri. Largest dateable forward supply shock in the city.",
      "https://www.airdna.co/vacation-rental-data/app/es/barcelona/barcelona/overview"),
    S("inside_airbnb", "Inside Airbnb", "https://insideairbnb.com/", "data_vendor",
      "short_stay", "residential", "international", "high", -1, "", "", "none", "", False,
      "public_download", "permitted", "str_yield", 2,
      "Free periodic scraped listing dumps by neighbourhood. The zero-cost cross-check on "
      "the paid AirDNA figures.", "https://insideairbnb.com/"),

    # ---------- prime and international: the foreign capital signal ----------
    S("lucasfox", "Lucas Fox", "https://www.lucasfox.com/", "prime_international",
      "sale,rent", "residential", "catalonia", "high", -1, "", "", "none", "Dils", False,
      "public_web", "unclear", "foreign_demand", 2,
      "Barcelona, Costa Brava, Maresme and Sitges. Costa Brava coverage is directly relevant "
      "given where the 10 August lunch is.", "https://www.lucasfox.com/offices/bcn.html"),
    S("engelvoelkers", "Engel and Voelkers Barcelona",
      "https://www.engelvoelkers.com/es/barcelona/", "prime_international",
      "sale,rent", "residential,commercial", "international", "high", -1, "", "", "none",
      "Engel und Voelkers AG", False, "public_web", "unclear", "foreign_demand", 2,
      "Over 30 years in the city. Villas, houses and flats across the prime districts.",
      "https://barcelonanavigator.com/barcelona-real-estate-agencies/"),
    S("aproperties", "aProperties", "https://www.aproperties.es/", "prime_international",
      "sale,rent", "residential", "barcelona", "high", -1, "", "", "none", "", False,
      "public_web", "unclear", "foreign_demand", 2,
      "High end, concentrated in the best Barcelona districts.",
      "https://www.aproperties.es/en/real-estate-barcelona"),
    S("bcn_advisors", "Bcn Advisors", "https://www.bcn-advisors.com/", "prime_international",
      "sale", "residential", "barcelona", "high", -1, "", "", "none", "", False,
      "public_web", "unclear", "foreign_demand", 2,
      "Luxury houses and flats in the exclusive Barcelona areas.",
      "https://www.bcn-advisors.com/en"),
    S("sothebys_realty", "Sotheby's International Realty",
      "https://www.sothebysrealty.com/", "prime_international",
      "sale", "residential", "international", "medium", -1, "", "", "none",
      "Anywhere Real Estate", False, "public_web", "unclear", "foreign_demand", 3,
      "Operates in Barcelona and on the Costa Brava. Global URL recorded; the local office "
      "domain was not confirmed in this pass.",
      "https://barcelonanavigator.com/barcelona-real-estate-agencies/"),
    S("barnes_international", "Barnes International",
      "https://www.barnes-international.com/", "prime_international",
      "sale", "residential", "international", "low", -1, "", "", "none", "", False,
      "public_web", "unclear", "foreign_demand", 3,
      "Prime international agency. Barcelona presence not confirmed in this pass, so treat "
      "the row as a lead rather than a fact.", ""),
    S("jamesedition", "JamesEdition", "https://www.jamesedition.com/", "prime_international",
      "sale", "residential", "international", "medium", -1, "", "", "none", "", False,
      "public_web", "unclear", "foreign_demand", 3,
      "Luxury marketplace, over 100,000 listings across Spain.",
      "https://www.estatefy.com/spain/spanish-property-sites-10-best-websites-for-real-estate-in-spain"),
    S("kyero", "Kyero", "https://www.kyero.com/", "prime_international",
      "sale,rent", "residential", "international", "medium", -1, "", "", "none", "", False,
      "public_web", "unclear", "foreign_demand", 3,
      "1 to 2 million monthly visits, English language, international buyers.",
      "https://immoedge.com/top-8-property-portals-in-spain/"),
    S("thinkspain", "thinkSPAIN", "https://www.thinkspain.com/", "prime_international",
      "sale,rent", "residential", "international", "medium", -1, "", "", "none", "", False,
      "public_web", "unclear", "foreign_demand", 3,
      "Expat reference rather than casual tourist traffic, so its audience skews to buyers "
      "who actually settle.",
      "https://www.agrucasa.com/noticia/where-to-sell-your-home-in-2026-a-guide-to-national-and-international-property-portals/17628/en/"),
    S("green_acres", "Green Acres", "https://www.green-acres.es/", "prime_international",
      "sale", "residential", "international", "medium", -1, "", "", "none", "", False,
      "public_web", "unclear", "foreign_demand", 3,
      "300,000 to 800,000 monthly visits, listings auto-translated into 29 languages.",
      "https://immoedge.com/top-8-property-portals-in-spain/"),
    S("rightmove_overseas", "Rightmove Overseas",
      "https://www.rightmove.co.uk/overseas-property/", "prime_international",
      "sale", "residential", "international", "medium", -1, "", "", "none", "Rightmove plc",
      False, "public_web", "prohibited", "foreign_demand", 3,
      "The UK buyer channel into Spain.",
      "https://www.agrucasa.com/noticia/where-to-sell-your-home-in-2026-a-guide-to-national-and-international-property-portals/17628/en/"),
    S("aplaceinthesun", "A Place in the Sun", "https://www.aplaceinthesun.com/",
      "prime_international", "sale", "residential", "international", "low", -1, "", "", "none",
      "", False, "public_web", "unclear", "foreign_demand", 3,
      "UK lifestyle buyer channel.", ""),

    # ---------- new build: where developers think demand is going ----------
    S("viviendasnuevas", "Viviendas Nuevas", "https://viviendasnuevas.com/", "new_build",
      "new_build,sale", "residential", "spain", "high", 546,
      "new-build developments, Barcelona province", "2026", "reported_search", "", False,
      "public_web", "unclear", "pipeline_supply", 2,
      "Dedicated new-build portal. Aggregates the developers below, so it is the cheapest "
      "single read on the forward pipeline.",
      "https://en.viviendasnuevas.com/barcelona"),
    S("metrovacesa", "Metrovacesa", "https://metrovacesa.com/", "developer",
      "new_build,sale", "residential", "spain", "high", 168,
      "developments listed on Viviendas Nuevas", "2026", "reported_search", "", False,
      "public_web", "unclear", "pipeline_supply", 3,
      "Largest single new-build presence found in the province.",
      "https://metrovacesa.com/en/developments/barcelona"),
    S("viacelere", "Via Celere", "https://www.viacelere.com/", "developer",
      "new_build,sale", "residential", "spain", "medium", 79,
      "developments listed on Viviendas Nuevas", "2026", "reported_search", "", False,
      "public_web", "unclear", "pipeline_supply", 3, "", "https://en.viviendasnuevas.com/barcelona"),
    S("culmia", "Culmia", "https://www.culmia.com/", "developer",
      "new_build,sale", "residential", "spain", "medium", 74,
      "developments listed on Viviendas Nuevas", "2026", "reported_search", "", False,
      "public_web", "unclear", "pipeline_supply", 3, "", "https://en.viviendasnuevas.com/barcelona"),
    S("habitat_inmobiliaria", "Habitat Inmobiliaria", "https://www.habitatinmobiliaria.com/",
      "developer", "new_build,sale", "residential", "spain", "medium", 50,
      "developments listed on Viviendas Nuevas", "2026", "reported_search", "", False,
      "public_web", "unclear", "pipeline_supply", 3, "", "https://en.viviendasnuevas.com/barcelona"),
    S("neinor_homes", "Neinor Homes", "https://www.neinorhomes.com/", "developer",
      "new_build,sale", "residential", "spain", "medium", -1, "", "", "none", "", False,
      "public_web", "unclear", "pipeline_supply", 3, "",
      "https://www.neinorhomes.com/en/promociones/barcelona/"),
    S("kronos_homes", "Kronos Homes", "https://kronoshomes.com/", "developer",
      "new_build,sale", "residential", "spain", "low", -1, "", "", "none", "", False,
      "public_web", "unclear", "pipeline_supply", 3,
      "Named as a Barcelona promoter, development count not confirmed in this pass.", ""),

    # ---------- commercial and offices ----------
    S("forcadell", "Forcadell", "https://www.forcadell.com/", "commercial",
      "sale,rent,commercial", "offices,retail,residential", "barcelona", "high", 1400,
      "active listings, all types", "2026", "reported_search", "", False, "public_web",
      "unclear", "commercial_market", 1,
      "The Barcelona commercial specialist and the best cover of the SMALL office and local "
      "premises segment. That is exactly the client's segment: he buys individual tenanted "
      "residential plus some offices, and explicitly not large offices or data centres, "
      "which is the part the global four barely touch.",
      "https://listingbarcelona.com/mejores-inmobiliarias-barcelona/"),
    S("cbre_es", "CBRE Spain", "https://www.cbre.es/", "commercial",
      "commercial", "offices,retail,land", "spain", "high", -1, "", "", "none", "CBRE Group",
      False, "public_download", "n_a", "commercial_market", 2,
      "Barcelona closed H1 2025 above 157,000 sqm take-up with prime yields adjusting to "
      "4.80 percent. Research is free to download and is the benchmark everyone quotes.",
      "https://www.cbre.es/en-gb/insights/figures/offices-market-data-figures-second-quarter-2025-spain"),
    S("jll_es", "JLL Spain", "https://www.jll.com/es-es", "commercial",
      "commercial", "offices,retail", "spain", "high", -1, "", "", "none", "JLL", False,
      "public_download", "n_a", "commercial_market", 2,
      "Publishes Barcelona Office Market Dynamics quarterly, Q1 2026 available.",
      "https://www.jll.com/es-es/insights/market-dynamics/barcelona-offices"),
    S("savills_es", "Savills Spain", "https://www.savills.es/", "commercial",
      "commercial,sale", "offices,retail,residential", "spain", "high", -1, "", "", "none",
      "Savills plc", False, "public_download", "n_a", "commercial_market", 3, "",
      "https://www.savills.es/publicaciones/research.aspx?rc=Spain"),
    S("cushman_wakefield_es", "Cushman and Wakefield Spain",
      "https://www.cushmanwakefield.com/es-es/spain", "commercial",
      "commercial", "offices,retail", "spain", "high", -1, "", "", "none",
      "Cushman and Wakefield", False, "public_download", "n_a", "commercial_market", 3,
      "Spain MarketBeat, quarterly.", "https://www.cushmanwakefield.com/en/spain/insights/spain-marketbeat"),
    S("colliers_es", "Colliers Spain", "https://www.colliers.es/", "commercial",
      "commercial", "offices,retail", "spain", "medium", -1, "", "", "none", "Colliers",
      False, "public_download", "n_a", "commercial_market", 3, "", ""),
    S("bnp_re_es", "BNP Paribas Real Estate Spain", "https://www.realestate.bnpparibas.es/",
      "commercial", "commercial", "offices,retail", "spain", "medium", -1, "", "", "none",
      "BNP Paribas", False, "public_download", "n_a", "commercial_market", 3, "", ""),

    # ---------- bank owned, distressed and auction ----------
    S("aliseda", "Aliseda Inmobiliaria", "https://www.alisedainmobiliaria.com/",
      "reo_distressed", "sale,rent", "residential,offices,retail,land", "spain",
      "medium", -1, "", "", "none", "Banco Santander", False, "public_web", "unclear",
      "discount_to_appraisal", 2,
      "Bank-owned stock. Published prices across this class already carry 15 to 30 percent "
      "discounts to appraisal depending on asset origin and time in portfolio. This is where "
      "a tenanted-residential buyer actually finds product, and almost no dashboard covers it.",
      "https://radarpro.ai/blog/que-inmobiliaria-gestiona-cada-banco-pisos"),
    S("altamira", "Altamira", "https://www.altamirainmuebles.com/", "reo_distressed",
      "sale,rent", "residential,offices,retail,land", "spain", "medium", -1, "", "", "none",
      "Santander and Apollo", False, "public_web", "unclear", "discount_to_appraisal", 2,
      "", "https://radarpro.ai/blog/que-inmobiliaria-gestiona-cada-banco-pisos"),
    S("haya_re", "Haya Real Estate", "https://www.haya.es/", "reo_distressed",
      "sale", "residential,land", "spain", "medium", -1, "", "", "none",
      "servicer for BBVA, Cajamar, Sareb", False, "public_web", "unclear",
      "discount_to_appraisal", 2, "", "https://radarpro.ai/blog/que-inmobiliaria-gestiona-cada-banco-pisos"),
    S("solvia", "Solvia", "https://www.solvia.es/", "reo_distressed",
      "sale,rent", "residential,offices,retail,land", "spain", "medium", -1, "", "", "none",
      "Intrum", False, "public_web", "unclear", "discount_to_appraisal", 2, "",
      "https://radarpro.ai/blog/que-inmobiliaria-gestiona-cada-banco-pisos"),
    S("servihabitat", "Servihabitat", "https://www.servihabitat.com/", "reo_distressed",
      "sale,rent", "residential,offices,retail,land", "spain", "medium", -1, "", "", "none",
      "CaixaBank", False, "public_web", "unclear", "discount_to_appraisal", 2, "",
      "https://radarpro.ai/blog/que-inmobiliaria-gestiona-cada-banco-pisos"),
    S("sareb", "Sareb", "https://www.sareb.es/", "reo_distressed",
      "sale", "residential,land", "spain", "medium", -1, "", "", "none",
      "Spanish state", False, "public_web", "unclear", "discount_to_appraisal", 3,
      "The bad bank. Its servicing contract was being retendered with Aliseda, Hipoges, "
      "Intrum, Servihabitat and Clikalia bidding, so the front door may change.",
      "https://www.ejeprime.com/residencial/aliseda-hipoges-intrum-servihabitat-y-clikalia-pujan-por-el-contrato-de-gestion-de-sareb"),
    S("boe_subastas", "Portal de Subastas del BOE", "https://subastas.boe.es/", "auction",
      "sale", "residential,offices,retail,land", "spain", "medium", -1, "", "", "none",
      "Agencia Estatal BOE", False, "public_download", "permitted", "discount_to_appraisal", 2,
      "Judicial and administrative auctions, published by the state and lawfully "
      "downloadable. Deepest discounts in the market and no portal covers it.", ""),

    # ---------- agencies and the professional shared pool ----------
    S("tecnocasa_es", "Tecnocasa", "https://www.tecnocasa.es/", "agency",
      "sale,rent", "residential", "spain", "high", -1, "", "", "none", "Tecnocasa", False,
      "public_web", "unclear", "asking_price_supply", 3,
      "Dense franchise network with hyperlocal domain in Sants and Horta and off-market "
      "inventory that never reaches the portals.",
      "https://listingbarcelona.com/mejores-inmobiliarias-barcelona/"),
    S("vivendex", "Vivendex", "https://www.vivendex.com/", "agency",
      "sale,rent,commercial", "residential,retail", "barcelona", "medium", -1, "", "", "none",
      "", False, "public_web", "unclear", "asking_price_supply", 3,
      "Barcelona and Reus. Has a Business and Retail arm relevant to the office side.",
      "https://www.vivendex.com/"),
    S("amat_immobiliaris", "Amat Immobiliaris", "https://www.amatimmobiliaris.cat/", "agency",
      "sale,rent,new_build", "residential", "barcelona", "medium", -1, "", "", "none", "",
      False, "public_web", "unclear", "asking_price_supply", 3,
      "Over 70 years in Barcelona with deep Eixample presence. Domain recorded as a "
      "candidate and resolved by the url_status check rather than assumed.",
      "https://listingbarcelona.com/mejores-inmobiliarias-barcelona/"),
    S("century21_es", "Century 21 Spain", "https://www.century21.es/", "agency",
      "sale,rent", "residential", "spain", "medium", -1, "", "", "none", "Century 21", False,
      "public_web", "unclear", "asking_price_supply", 3,
      "Franchise network with Barcelona offices including the Zona Alta.", "https://www.propdatos.es/"),
    S("remax_es", "RE/MAX Spain", "https://www.remax.es/", "agency",
      "sale,rent", "residential,commercial", "spain", "medium", -1, "", "", "none", "RE/MAX",
      False, "public_web", "unclear", "asking_price_supply", 3, "", ""),
    S("apibolsa", "Apibolsa MLS", "https://www.apibolsa.es/", "mls",
      "sale,rent", "residential,commercial", "catalonia", "medium", -1, "", "", "none",
      "API colleges and associations", False, "none_known", "prohibited",
      "asking_price_supply", 2,
      "The professional shared pool. API Catalunya also runs its own MLS, APIALIA. Shared "
      "listings sit behind a multiple-agency mandate, so this stock is real but member only. "
      "A partnership route, not a scraping route.",
      "https://www.apibolsa.es/bolsa-inmobiliaria-nosotros-mls.html"),

    # ---------- vendors that resell aggregated listings: the Buy option ----------
    S("casafari", "CASAFARI", "https://www.casafari.com/", "data_vendor",
      "sale,rent", "residential,commercial", "international", "high", -1, "", "", "none",
      "", True, "licensed_aggregator", "n_a", "asking_price_supply", 1,
      "Aggregates 30 plus portals, deduplicates and exposes price history through an API. "
      "Lisbon based, founded 2018. This is the closest off-the-shelf answer to the client's "
      "brief and belongs on the existing-solutions slide, not just in the build.",
      "https://www.casafari.com/"),
    S("brainsre", "Brainsre", "https://www.brainsre.com/", "data_vendor",
      "sale", "residential,offices,retail,land", "spain", "high", -1, "", "", "none", "",
      True, "licensed_aggregator", "n_a", "asking_price_supply", 1,
      "API covering historical listings, land registry transactions and new build in one "
      "place. The only vendor found that joins listings to registry transactions.",
      "https://www.brainsre.com/"),
    S("idealista_data", "idealista/data", "https://www.idealista.com/data/", "data_vendor",
      "sale,rent", "residential,commercial", "spain", "high", -1, "", "", "none",
      "idealista SA", True, "paid_data_product", "n_a", "asking_price_supply", 1,
      "The lawful route to idealista's own data. Separate row from the portal because it is "
      "a different acquisition path with different terms, and the portal itself prohibits "
      "scraping.", "https://www.idealista.com/en/data/"),
    S("tinsa", "Tinsa Digital", "https://www.tinsa.es/", "data_vendor",
      "sale", "residential,offices,retail", "spain", "high", -1, "", "", "none", "Tinsa",
      True, "paid_data_product", "n_a", "asking_price_supply", 2,
      "AVM approved by the European AVM Alliance, built on 300,000 physically inspected "
      "valuations a year, with market and supply history back to 1985. Also distributed "
      "through CARTO, which matters if the dashboard is map first.",
      "https://carto.com/blog/real-estate-data-tinsa-digital"),
    S("urbandata_analytics", "urbanData Analytics by Accumin",
      "https://www.urbandataanalytics.com/", "data_vendor",
      "sale,rent", "residential", "spain", "high", -1, "", "", "none", "Accumin", True,
      "paid_data_product", "n_a", "asking_price_supply", 2,
      "Founded 2015, real-estate big data, valuation models and market indicators. Joined "
      "Accumin in 2024.", "https://www.urbandataanalytics.com/"),
    S("gloval", "Gloval", "https://www.gloval.es/", "data_vendor",
      "sale", "residential,offices", "spain", "medium", -1, "", "", "none", "Gloval", False,
      "paid_data_product", "n_a", "asking_price_supply", 3,
      "Real-time AVM for portfolios and individual assets.", "https://www.propdatos.es/"),
    S("grupo_st", "Grupo ST, Sociedad de Tasacion", "https://www.st-tasacion.es/",
      "data_vendor", "sale", "residential", "spain", "medium", -1, "", "", "none",
      "Sociedad de Tasacion", False, "paid_data_product", "n_a", "asking_price_supply", 3,
      "AVM for Spanish portfolios.", "https://www.propdatos.es/"),
    S("propdatos", "PropDatos", "https://www.propdatos.es/", "data_vendor",
      "sale,rent", "residential,offices,retail,land", "spain", "medium", -1, "", "", "none",
      "", False, "public_web", "n_a", "asking_price_supply", 3,
      "Directory of 110 Spanish real-estate data sources across 13 categories. A checklist "
      "for finding sources, not a source in itself.", "https://www.propdatos.es/"),
]

UA = ("Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) "
      "Chrome/124.0 Safari/537.36")


def check(url: str) -> str:
    """Resolve a URL and report what actually happened. Never raises."""
    req = urllib.request.Request(url, headers={"User-Agent": UA,
                                               "Accept-Language": "es-ES,es;q=0.9,en;q=0.8"})
    try:
        with urllib.request.urlopen(req, timeout=20) as r:
            return str(r.status)
    except urllib.error.HTTPError as e:
        return f"http_{e.code}"          # 403 usually means live but bot-blocked
    except ssl.SSLError as e:
        return f"ssl_error:{type(e).__name__}"
    except urllib.error.URLError as e:
        reason = getattr(e, "reason", e)
        return f"url_error:{type(reason).__name__}"
    except Exception as e:                # noqa: BLE001 - a check must never abort the build
        return f"error:{type(e).__name__}"


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--no-check", action="store_true",
                    help="skip the live URL resolution pass")
    a = ap.parse_args()

    now = dt.datetime.now().astimezone().isoformat(timespec="seconds")
    rows = [dict(r) for r in SOURCES]

    ids = [r["source_id"] for r in rows]
    assert len(ids) == len(set(ids)), "duplicate source_id"

    if a.no_check:
        for r in rows:
            r["url_status"], r["url_checked_at"] = "not_checked", ""
    else:
        with cf.ThreadPoolExecutor(max_workers=8) as ex:
            for r, status in zip(rows, ex.map(check, [r["url"] for r in rows])):
                r["url_status"], r["url_checked_at"] = status, now
        ok = sum(1 for r in rows if r["url_status"] == "200")
        print(f"url check: {ok}/{len(rows)} resolved 200")
        for r in rows:
            if r["url_status"] != "200":
                print(f"  {r['url_status']:<28} {r['source_id']:<22} {r['url']}")

    for r in rows:
        r["ingested_at"] = now

    db = lancedb.connect(LAKE)
    names = db.list_tables()
    names = getattr(names, "tables", names)
    tbl = db.open_table(TABLE) if TABLE in names else db.create_table(TABLE, schema=SCHEMA)
    (tbl.merge_insert("source_id").when_matched_update_all()
        .when_not_matched_insert_all().execute(pa.Table.from_pylist(rows, schema=SCHEMA)))

    print(f"\n{TABLE}: {tbl.count_rows()} rows")
    by = {}
    for r in rows:
        by[r["source_class"]] = by.get(r["source_class"], 0) + 1
    for k, n in sorted(by.items(), key=lambda x: -x[1]):
        print(f"  {k:<20} {n:>3}")


if __name__ == "__main__":
    main()
