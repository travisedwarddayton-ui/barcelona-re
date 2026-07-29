#!/usr/bin/env python3
"""Source contracts: the unit of work is a config row, not a codebase.

Seventy nine hand written scrapers is seventy nine things that rot. One runtime
driven by a contract means adding platform eighty is a JSON file.

A contract declares HOW to find cards and HOW to read each field. Field readers
are deliberately small and composable, because the three portals measured on
2026-07-28 need three different strategies:

  habitaclia  every card carries a full data-* attribute set (id, href,
              transaction, property subtype, professional vs private). Read
              attributes. Most stable shape of the three.
  fotocasa    tailwind utility classes that will churn, but the listing id is
              in the href and everything else is in the card text. Read the
              link and regex the text. Never bind to those class names.
  pisos.com   stable BEM classes (.ad-preview), id attribute, data-lnk-href,
              and it sometimes publishes the door number in the title.

Readers:
  attr        card attribute, optional value map
  css_text    text of the first node matching a selector
  css_attr    attribute of the first node matching a selector
  regex       regex over the card's flattened text
  link_regex  regex over the card's first href
  const       fixed value
"""
from __future__ import annotations

import dataclasses
import json
import pathlib

CONTRACT_DIR = pathlib.Path(__file__).resolve().parent.parent / "contracts"


@dataclasses.dataclass(frozen=True)
class Contract:
    source_id: str
    base_url: str
    strategy: str                 # html_crawl | api | bulk_download
    list_urls: dict               # transaction_type -> page-1 URL
    page_template: str            # {url} and {page} placeholders
    card_selector: str          # css selector, or the script id for json_script
    fields: dict                  # canonical_name -> reader spec
    image: dict                   # {selector, attr, max_images} or a json_list reader
    records_path: str = ""        # json_script: dotted path to the listings array
    partitions: list = dataclasses.field(default_factory=list)
                                  # query-space partition values. Portals cap how deep
                                  # pagination reaches: fotocasa served 7,315 unique ads
                                  # against a claimed 14,678 city total, and habitaclia
                                  # stops dead at 80. Splitting the query by barri puts
                                  # every partition below the ceiling, which is the only
                                  # way to reach full inventory.
    ld_json: dict = dataclasses.field(default_factory=dict)
                                  # html_crawl sources often ship schema.org JSON-LD next
                                  # to the cards, carrying fields the DOM never shows.
                                  # pisos.com publishes GeoCoordinates for every card that
                                  # way and the card markup has no coordinates at all.
                                  # {"join": "url", "fields": {"lat": "geo.latitude", ...}}
                                  # join is the LD key matched against the card's url by
                                  # URL path, so absolute and relative forms still meet.
    keep_raw: list = dataclasses.field(default_factory=list)
    proxy: str = ""               # per-source egress, e.g. socks5h://127.0.0.1:1055
                                  # set when a source must leave via a specific route
    rate_limit_rps: float = 0.5
    max_pages: int = 30
    coverage_threshold: float = 0.6
    version: int = 1
    notes: str = ""

    @property
    def min_delay(self) -> float:
        return 1.0 / self.rate_limit_rps if self.rate_limit_rps else 0.0

    @classmethod
    def load(cls, source_id: str) -> "Contract":
        path = CONTRACT_DIR / f"{source_id}.json"
        if not path.exists():
            raise FileNotFoundError(
                f"no contract for '{source_id}'. Contracts live in {CONTRACT_DIR}")
        d = json.loads(path.read_text())
        known = {f.name for f in dataclasses.fields(cls)}
        unknown = set(d) - known
        if unknown:
            raise ValueError(f"{source_id}: unknown contract keys {sorted(unknown)}")
        return cls(**d)

    def save(self) -> None:
        """Write back, e.g. after the heal node re-derives a field reader."""
        path = CONTRACT_DIR / f"{self.source_id}.json"
        path.write_text(json.dumps(dataclasses.asdict(self), indent=2,
                                   ensure_ascii=False))

    def bump(self, **changes) -> "Contract":
        return dataclasses.replace(self, version=self.version + 1, **changes)


def available() -> list[str]:
    return sorted(p.stem for p in CONTRACT_DIR.glob("*.json"))
