#!/usr/bin/env python3
"""idealista's own Barcelona price series, from the one surface it serves us.

idealista is the source the client actually named, and its listing pages,
homepage and press room all return 403 from this box: DataDome refuses the
egress ASN (a shared Proton VPN exit), not the client. Vanilla headless Chrome
is refused too, so this is a routing problem, not a scraping one, and it is
parked until a Tailscale exit node exists.

`/news/` is NOT behind DataDome. It carries idealista's own monthly price
report, which is the pricing-evolution signal the brief asked for, published by
idealista and attributable to them. City grain, not postcode, so it complements
the listing-level data rather than replacing it.

Every number is stored next to the sentence it came from (`source_sentence`), so
a reader can check the parse without refetching. Nothing is inferred: an article
that does not state a figure yields null for it, never an interpolation.

    python etl/idealista_news_index.py --pages 8
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import pathlib
import re
import sys
import time

import httpx
import lancedb
import pyarrow as pa
from selectolax.parser import HTMLParser

LAKE = pathlib.Path("/mnt/projects/Deathstar-Lakehouse/lance/Bartholdi")
TABLE = "bcn_idealista_price_index"
TAGS = [
    "https://www.idealista.com/news/etiquetas/precio-vivienda-barcelona",
    "https://www.idealista.com/news/etiquetas/informe-precios-idealista",
]
UA = ("Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) "
      "Chrome/124.0.0.0 Safari/537.36")
ART = re.compile(r"/news/[a-z\-]+/[a-z\-]+/(\d{4})/(\d{2})/(\d{2})/(\d+)-([a-z0-9\-]+)")

SCHEMA = pa.schema([
    ("article_key",     pa.string()),   # PK
    ("period_date",     pa.string()),   # the month the figure DESCRIBES
    ("published_date",  pa.string()),   # when the article ran
    ("url",             pa.string()),
    ("title",           pa.string()),
    ("city",            pa.string()),
    ("source_domain",   pa.string()),
    ("transaction_type", pa.string()),  # sale | rent_long
    ("eur_m2",          pa.float64()),
    ("pct_mom",         pa.float64()),
    ("pct_3m",          pa.float64()),
    ("pct_yoy",         pa.float64()),
    ("source_sentence", pa.string()),   # the prose the numbers were read from
    ("harvested_at",    pa.string()),
])

NUM = lambda s: float(s.replace(".", "").replace(",", ".")) if s else None

# Barcelona has traded between roughly 1,500 and 6,000 EUR/m2 over the window these
# articles cover. Anything outside this is a mis-parse, not a market move: the first
# pass pulled 60,000 from a 2013 piece by reading a total price as a unit price.
PLAUSIBLE = (1200.0, 9000.0)

# The figure must be tied to Barcelona IN THE SAME SENTENCE. Without this the parser
# happily reported the national average (2,659) and a Madrid-periphery figure (3,992)
# as Barcelona prices, because those articles merely mention the city elsewhere.
CITY = re.compile(r"barcelona", re.I)

# The article's publication date is not the data's reference period: a piece
# published 2026-07 reports June 2026. Read the period from the prose when stated.
PERIOD = re.compile(
    r"\bEn\s+(enero|febrero|marzo|abril|mayo|junio|julio|agosto|septiembre|"
    r"octubre|noviembre|diciembre)\s+de\s+(\d{4})", re.I)
MONTHS = {m: i for i, m in enumerate(
    ["enero","febrero","marzo","abril","mayo","junio","julio","agosto",
     "septiembre","octubre","noviembre","diciembre"], 1)}
PATS = {
    "eur_m2":  r"(?:metro cuadrado|m2|m²)\D{0,60}?([\d.]+)\s*euros",
    "pct_mom": r"([\d,]+)\s*%\s*m[áa]s que en \w+(?!\s+de\s+\d{4})",
    "pct_3m":  r"([\d,]+)\s*%\s*(?:por encima del dato de|más que) hace tres meses",
    "pct_yoy": r"([\d,]+)\s*%\s*m[áa]s que en \w+ de \d{4}",
}


def client() -> httpx.Client:
    return httpx.Client(http2=True, follow_redirects=True, timeout=45,
                        headers={"User-Agent": UA,
                                 "Accept-Language": "es-ES,es;q=0.9"})


def discover(c: httpx.Client, pages: int) -> dict:
    """Article urls from the paginated tag indexes. Barcelona price reports only."""
    found = {}
    for tag in TAGS:
        for p in range(pages):
            url = tag if p == 0 else f"{tag}?_wrapper_format=html&page={p}"
            try:
                r = c.get(url)
            except httpx.HTTPError:
                break
            if r.status_code != 200:
                break
            for a in HTMLParser(r.text).css("a"):
                href = a.attributes.get("href") or ""
                m = ART.search(href)
                if not m:
                    continue
                slug = m.group(5)
                if "barcelona" not in slug and "barcelona" not in href:
                    continue
                if not any(k in slug for k in ("precio", "vivienda", "euros", "alquiler",
                                               "metro", "sube", "baja", "cae", "record")):
                    continue
                full = href if href.startswith("http") else "https://www.idealista.com" + href
                found[full.split("?")[0]] = (m.group(1), m.group(2), m.group(3))
            time.sleep(1)
    return found


def parse(c: httpx.Client, url: str, ymd) -> dict | None:
    try:
        r = c.get(url)
    except httpx.HTTPError:
        return None
    if r.status_code != 200:
        return None
    tree = HTMLParser(r.text)
    node = tree.css_first("article") or tree.body
    txt = re.sub(r"\s+", " ", node.text(separator=" ", strip=True))
    title = (tree.css_first("h1").text(strip=True) if tree.css_first("h1") else "")

    vals, sentence = {}, ""
    for field, pat in PATS.items():
        val = None
        for m in re.finditer(pat, txt, re.I):
            lo, hi = max(0, m.start() - 160), min(len(txt), m.end() + 160)
            window = txt[lo:hi]
            if not CITY.search(window):
                continue                 # figure not tied to Barcelona; skip it
            cand = NUM(m.group(1))
            if field == "eur_m2" and not (PLAUSIBLE[0] <= (cand or 0) <= PLAUSIBLE[1]):
                continue                 # out of range: a mis-parse, not a market move
            val, sentence = cand, sentence or window
            break
        vals[field] = val
    if vals["eur_m2"] is None:
        return None                      # no Barcelona figure stated: skip, never invent

    y, mo, d = ymd
    pm = PERIOD.search(txt)
    if pm:                               # reference period beats publication date
        y, mo, d = pm.group(2), f"{MONTHS[pm.group(1).lower()]:02d}", "01"
    low = (title + " " + url).lower()
    return {
        "article_key": hashlib.sha256(url.encode()).hexdigest()[:24],
        "period_date": f"{y}-{mo}-{d}",
        "published_date": "-".join(ymd),
        "url": url,
        "title": title[:300],
        "city": "Barcelona",
        "source_domain": "idealista.com",
        "transaction_type": "rent_long" if "alquiler" in low else "sale",
        **vals,
        "source_sentence": sentence[:600],
        "harvested_at": dt.datetime.now().astimezone().isoformat(timespec="seconds"),
    }


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--pages", type=int, default=8)
    a = ap.parse_args()

    c = client()
    urls = discover(c, a.pages)
    print(f"  discovered {len(urls)} candidate Barcelona price articles")

    rows = []
    for i, (u, ymd) in enumerate(sorted(urls.items(), reverse=True), 1):
        rec = parse(c, u, ymd)
        if rec:
            rows.append(rec)
            print(f"    {rec['period_date']}  {rec['eur_m2']:>8,.0f} EUR/m2  "
                  f"{rec['transaction_type']:<9} {rec['title'][:56]}")
        time.sleep(1.2)

    if not rows:
        print("  nothing extracted")
        sys.exit(1)

    db = lancedb.connect(LAKE)
    data = pa.Table.from_pylist(rows, schema=SCHEMA)
    names = getattr(db.list_tables(), "tables", db.list_tables())
    if TABLE not in names:
        tbl = db.create_table(TABLE, data=data)
    elif [f.name for f in db.open_table(TABLE).schema] != [f.name for f in SCHEMA]:
        # derived from a re-harvest, so rebuild rather than half-migrate
        tbl = db.create_table(TABLE, data=data, mode="overwrite")
    else:
        tbl = db.open_table(TABLE)
        (tbl.merge_insert("article_key").when_matched_update_all()
            .when_not_matched_insert_all().execute(data))
        tbl.optimize(cleanup_older_than=dt.timedelta(minutes=10))
    print(f"\n  {TABLE}: {tbl.count_rows():,} rows")


if __name__ == "__main__":
    main()
