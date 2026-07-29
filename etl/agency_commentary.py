#!/usr/bin/env python3
"""Agency-published market commentary, from whatever sitemap the agency advertises.

WHY. The portal crawl gives an agency's stock but never its reasoning. Engel & Voelkers
holds 759 listings in `listings_fact` and Lucas Fox 319, so their inventory is already
modelled; what is missing is how they read the market, which streets they push, and what
they tell owners about timing. They publish exactly that, openly, in a sitemap.

WHY A SITEMAP AND NOT A CRAWL. E&V's robots.txt disallows every search path
(`*/search/*`, `*/propertysearch?*` and the translations of both) and permits the rest.
A sitemap is the operator telling crawlers what to fetch, so reading it is the permitted
route by construction and it never touches a disallowed path. Lucas Fox is the same shape
on paper, Crawl-delay 10 and a sitemap advertised, but Cloudflare refuses this egress, so
that one waits for a clean IP rather than a workaround.

ATTRIBUTION IS PART OF THE ROW. Every record carries the publisher, the canonical url and
the publication date, because this is someone else's writing held for analysis. Anything
downstream quotes and links; nothing restates it as ours. The agent prompt rule about
naming sources applies here more than anywhere else in the model.

ONE LANGUAGE. The es/ca/en article sets are translations of the same pieces, so harvesting
all three would triple the corpus and tell you nothing new. Pick one with --include.

    python etl/agency_commentary.py --agency "Engel & Voelkers" \
        --sitemap https://www.engelvoelkers.com/es/sitemap.xml \
        --include '/es/es/resources/' --limit 5
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import pathlib
import re
import sys
import time
import urllib.error
import urllib.request

import lancedb
import pyarrow as pa
from selectolax.parser import HTMLParser

LAKE = pathlib.Path("/mnt/projects/Deathstar-Lakehouse/lance/Bartholdi")
DST = "agency_commentary"
UA = ("Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) "
      "Chrome/126.0.0.0 Safari/537.36")
BODY_CAP = 40000

SCHEMA = pa.schema([
    ("doc_id",         pa.string()),     # PK: sha256(url)[:24]
    ("agency",         pa.string()),
    ("publisher",      pa.string()),
    ("url",            pa.string()),
    ("title",          pa.string()),
    ("lang",           pa.string()),
    ("section",        pa.string()),
    ("published_at",   pa.string()),
    ("lastmod",        pa.string()),     # from the sitemap, not the page
    ("body_text",      pa.string()),
    ("body_chars",     pa.int32()),
    ("mentions_barcelona", pa.bool_()),
    ("source_sitemap", pa.string()),
    ("harvested_at",   pa.string()),
])

LOC = re.compile(r"<loc>\s*([^<\s]+)\s*</loc>", re.I)
URLBLOCK = re.compile(r"<url>(.*?)</url>", re.S | re.I)
LASTMOD = re.compile(r"<lastmod>\s*([^<\s]+)\s*</lastmod>", re.I)
ARTICLE_TYPES = {"Article", "NewsArticle", "BlogPosting", "WebPage"}


def fetch(url: str, tries: int = 4) -> str | None:
    for attempt in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA})
            with urllib.request.urlopen(req, timeout=90) as r:
                return r.read().decode("utf-8", "replace")
        except urllib.error.HTTPError as e:
            if e.code in (403, 404, 410) or attempt == tries - 1:
                return None
            time.sleep(3 * (2 ** attempt))
        except Exception:
            if attempt == tries - 1:
                return None
            time.sleep(3 * (2 ** attempt))
    return None


def sitemap_entries(url: str) -> list[tuple[str, str]]:
    """(loc, lastmod). Follows one level of sitemap index, which is all any of these use."""
    body = fetch(url)
    if not body:
        return []
    if "<sitemapindex" in body[:400].lower():
        out = []
        for child in LOC.findall(body):
            out.extend(sitemap_entries(child))
            time.sleep(1)
        return out
    out = []
    for block in URLBLOCK.findall(body):
        loc = LOC.search(block)
        if not loc:
            continue
        lm = LASTMOD.search(block)
        out.append((loc.group(1), lm.group(1) if lm else ""))
    return out


def ld_article(tree: HTMLParser) -> dict:
    """Headline and date out of JSON-LD when the page publishes it. More reliable than
    scraping a heading, and it is the publisher's own statement of both."""
    for node in tree.css('script[type="application/ld+json"]'):
        try:
            data = json.loads(node.text())
        except Exception:
            continue
        for obj in (data if isinstance(data, list) else [data]):
            if not isinstance(obj, dict):
                continue
            graph = obj.get("@graph") if isinstance(obj.get("@graph"), list) else [obj]
            for g in graph:
                if not isinstance(g, dict):
                    continue
                t = g.get("@type")
                types = {t} if isinstance(t, str) else set(t or [])
                if types & ARTICLE_TYPES:
                    return {"headline": g.get("headline") or g.get("name") or "",
                            "published": (g.get("datePublished")
                                          or g.get("dateModified") or "")[:10],
                            "body": g.get("articleBody") or ""}
    return {}


def body_text(tree: HTMLParser) -> str:
    for sel in ("article", "main", "div[class*=content]", "body"):
        node = tree.css_first(sel)
        if node is None:
            continue
        for junk in node.css("script, style, nav, header, footer, form, noscript"):
            junk.decompose()
        txt = re.sub(r"\s+", " ", node.text(separator=" ", strip=True))
        if len(txt) > 400:
            return txt
    return ""


def harvest(url: str, lastmod: str, agency: str, publisher: str,
            sitemap: str, now: str) -> dict | None:
    html = fetch(url)
    if not html:
        return None
    tree = HTMLParser(html)
    ld = ld_article(tree)
    h1 = tree.css_first("h1")
    title = (ld.get("headline") or (h1.text(strip=True) if h1 else "")).strip()
    body = (ld.get("body") or "").strip() or body_text(tree)
    body = body[:BODY_CAP]
    parts = [p for p in url.split("/") if p]
    lang = parts[3] if len(parts) > 3 else ""
    section = parts[4] if len(parts) > 4 else ""
    return dict(
        doc_id=hashlib.sha256(url.encode()).hexdigest()[:24],
        agency=agency, publisher=publisher, url=url, title=title[:400],
        lang=lang, section=section,
        published_at=ld.get("published", "") or "",
        lastmod=lastmod,
        body_text=body, body_chars=len(body),
        mentions_barcelona=bool(re.search(r"barcelona", title + " " + body, re.I)),
        source_sitemap=sitemap, harvested_at=now)


def flush(rows: list[dict]) -> int:
    if not rows:
        return 0
    uniq = {r["doc_id"]: r for r in rows}
    data = pa.Table.from_pylist(list(uniq.values()), schema=SCHEMA)
    db = lancedb.connect(LAKE)
    names = getattr(db.list_tables(), "tables", db.list_tables())
    if DST not in names:
        db.create_table(DST, data=data)
    else:
        tbl = db.open_table(DST)
        (tbl.merge_insert("doc_id").when_matched_update_all()
            .when_not_matched_insert_all().execute(data))
        tbl.optimize(cleanup_older_than=dt.timedelta(minutes=10))
    return len(uniq)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--sitemap", required=True)
    ap.add_argument("--agency", required=True)
    ap.add_argument("--publisher", default="")
    ap.add_argument("--include", default="", help="substring or regex the url must match")
    ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--sleep", type=float, default=2.0)
    ap.add_argument("--write", action="store_true")
    ap.add_argument("--flush-every", type=int, default=50)
    a = ap.parse_args()
    now = dt.datetime.now().astimezone().isoformat(timespec="seconds")
    publisher = a.publisher or a.agency

    entries = sitemap_entries(a.sitemap)
    print(f"sitemap: {len(entries):,} urls")
    if a.include:
        pat = re.compile(a.include)
        entries = [(u, lm) for u, lm in entries if pat.search(u)]
        print(f"matching {a.include!r}: {len(entries):,}")
    if a.limit:
        entries = entries[:a.limit]

    rows, pending, landed, failed, bcn = [], [], 0, 0, 0
    for i, (url, lm) in enumerate(entries, 1):
        row = harvest(url, lm, a.agency, publisher, a.sitemap, now)
        if not row or row["body_chars"] < 200:
            failed += 1
        else:
            rows.append(row)
            pending.append(row)
            bcn += bool(row["mentions_barcelona"])
        if i % 25 == 0 or i == len(entries):
            print(f"  [{i:>4}/{len(entries)}] kept {len(rows)}  barcelona {bcn}  thin/failed {failed}")
        if a.write and len(pending) >= a.flush_every:
            landed += flush(pending)
            pending = []
            print(f"    ... {landed:,} landed")
        time.sleep(a.sleep)

    print(f"\nkept {len(rows):,}  mentioning Barcelona {bcn:,}  thin or failed {failed:,}")
    if rows:
        yrs = sorted({r["published_at"][:4] for r in rows if r["published_at"][:4].isdigit()})
        if yrs:
            print(f"published {yrs[0]}-{yrs[-1]}")
        print(f"median body chars: {sorted(r['body_chars'] for r in rows)[len(rows)//2]:,}")
    if not a.write:
        print("\nDRY RUN. Nothing written. Re-run with --write.")
        return
    landed += flush(pending)
    tbl = lancedb.connect(LAKE).open_table(DST)
    print(f"\n{DST}: {tbl.count_rows():,} rows ({landed:,} this run)")


if __name__ == "__main__":
    main()
