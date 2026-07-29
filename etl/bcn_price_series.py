#!/usr/bin/env python3
"""Barcelona price and rent history, per barri, from the sources that publish it.

WHY THIS EXISTS. `re_catalog` records that this model has no price series, and the app
says so on screen: every listing observation sat inside one crawl window, so "how have
prices moved" was unanswerable. The archive load addresses part of it with a page-one
sample. This addresses the rest properly, and it turns out the Ajuntament publishes what
was wanted, at barri grain, as open data:

  habitatges-2na-ma   ASKING EUR/m2 per barri, one CSV per year. Its own notes say the
                      figures are idealista's, for every barri in the city. That is the
                      full-inventory number computed by the portal, not thirty cards off
                      page one, and it needs no crawl of any kind.
  h2mave-*            SELLING price per barri: totals, per-m2 series, and an index.
  qww9-bvhh           INCASOL registered contract rents, from the deposit registry. The
                      rent actually contracted, which is the only legally meaningful one
                      in a zona tensionada, where portal asking rents are not achievable.

The `opendata:mercat` row in `re_dim_source` was audited as a ledger error because no
asking series existed in the model. The ledger was right about the SOURCE; the series had
simply never been ingested. That distinction matters: one is a bad source, the other is
work not done.

WHAT IT IS NOT. These are barri aggregates, published annually. They do not price a unit
and they are not a substitute for the comparables. Their job is the time axis.

    python etl/bcn_price_series.py            # dry run
    python etl/bcn_price_series.py --write
"""
from __future__ import annotations

import argparse
import csv
import datetime as dt
import io
import pathlib
import re
import sys
import time
import urllib.request

import lancedb
import pyarrow as pa

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
from agents import normalise as N                                    # noqa: E402

LAKE = pathlib.Path("/mnt/projects/Deathstar-Lakehouse/lance/Bartholdi")
DST = "re_fact_price_series"

CKAN = "https://opendata-ajuntament.barcelona.cat/data/api/3/action/package_show?id="
SOCRATA_RENT = "https://analisi.transparenciacatalunya.cat/resource/qww9-bvhh.json"
BCN_INE = "08019"                       # Barcelona city, for the municipal rent series
UA = "barcelona-re/1.0 (real estate research; contact via repo)"

# metric vocabulary. Unit is carried per row rather than implied by the name, because
# these datasets mix EUR/m2, EUR total, an index and a percentage change, and reading one
# as another is the single easiest way to publish a wrong chart.
#
# The first pass proved the point on itself. The CKAN titles are near-identical across the
# h2mave family and do not say which is which, so these were labelled by guess, and three
# of seven were wrong: totalt1b, totalt3b and anualt3b are INDEX series and were landed as
# euros. Ranges gave it away instantly, 35 to 293 under a EUR/m2 label in a city that
# trades between 1,000 and 10,000. Hence PLAUSIBLE below: the label now has to survive
# contact with the data, and a series that fails is rejected loudly instead of landing.
DATASETS = {
    "habitatges-2na-ma":   ("asking_eur_m2",       "EUR/m2", "idealista via Open Data BCN"),
    "h2mave-totalt4b":     ("selling_eur_total",   "EUR",    "Open Data BCN"),
    "h2mave-totalt1b":     ("selling_index",       "index",  "Open Data BCN"),
    "h2mave-totalt2b":     ("selling_pct_change",  "%",      "Open Data BCN"),
    "h2mave-totalt3b":     ("selling_index",       "index",  "Open Data BCN"),
    "h2mave-anualt1b":     ("selling_index_2008",  "index",  "Open Data BCN"),
    "h2mave-anualt2b":     ("selling_pct_change",  "%",      "Open Data BCN"),
    "h2mave-anualt3b":     ("selling_index",       "index",  "Open Data BCN"),
}

# A value outside its metric's range is a mislabelled series or a mis-parse, never a
# market move. Barcelona has traded roughly 1,000-10,000 EUR/m2 across this whole window.
PLAUSIBLE = {
    "asking_eur_m2":      (500.0, 12000.0),
    "selling_eur_m2":     (500.0, 12000.0),
    "selling_eur_total":  (30000.0, 5_000_000.0),
    "selling_index":      (5.0, 500.0),
    "selling_index_2008": (5.0, 500.0),
    "selling_pct_change": (-70.0, 70.0),
    "rent_eur_month":     (100.0, 6000.0),
}

# 2009-2012 files head their value column MITJANA and carry the year only in the file
# name; 2013-2015 name the column after the year. Same dataset, two shapes.
FILE_YEAR = re.compile(r"(20\d{2})")
# "2011/10" is a year-on-year CHANGE column, not a level. Landing it as a level is how a
# -4.5% becomes a price.
YOY = re.compile(r"^(20\d{2})\s*/\s*\d{2}$")

SCHEMA = pa.schema([
    ("series_key",   pa.string()),      # PK: dataset|codi_barri|year|metric
    ("dataset",      pa.string()),
    ("metric",       pa.string()),
    ("unit",         pa.string()),
    ("codi_barri",   pa.int32()),       # 0 = the whole city
    ("nom_barri",    pa.string()),
    ("codi_districte", pa.int32()),
    ("year",         pa.int32()),
    ("value",        pa.float64()),
    ("n",            pa.int32()),       # contracts behind the figure, where published
    ("scope",        pa.string()),      # barri | city | municipality
    ("provider",     pa.string()),
    ("source_url",   pa.string()),
    ("harvested_at", pa.string()),
])

# "1. el Raval" -> (1, "el Raval"). The prefix IS codi_barri, which is a real join key
# and far safer than matching the name, where accents and articles drift between files.
BARRI = re.compile(r"^\s*(\d+)\.\s*(.+?)\s*$")
YEAR = re.compile(r"^(19|20)\d{2}$")


def get(url: str, tries: int = 4) -> bytes:
    """The CKAN endpoint is flaky: the first run lost the asking series to a read timeout
    and two more packages to a 500, and reported them as if the datasets did not exist.
    A transient failure must not be indistinguishable from a missing source, so it retries
    with backoff and only then gives up loudly."""
    last = None
    for attempt in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA})
            with urllib.request.urlopen(req, timeout=120) as r:
                return r.read()
        except Exception as e:                       # timeouts and 5xx alike
            last = e
            if attempt < tries - 1:
                time.sleep(3 * (2 ** attempt))
    raise last


def decode(raw: bytes) -> str:
    """These files are not consistently encoded: some are UTF-8, some cp1252. Guessing
    wrong turns 'Gòtic' into mojibake and silently forks the barri name."""
    for enc in ("utf-8-sig", "utf-8", "cp1252", "latin-1"):
        try:
            return raw.decode(enc)
        except UnicodeDecodeError:
            continue
    return raw.decode("latin-1", "replace")


def resources(package: str) -> list[tuple[str, str]]:
    import json
    d = json.loads(get(CKAN + package))["result"]
    return [(r.get("name") or "", r["url"]) for r in d.get("resources", [])
            if (r.get("format") or "").upper() == "CSV"]


def parse_csv(text: str, dataset: str, metric: str, unit: str,
              provider: str, url: str, now: str, fname: str = "",
              rejected: list | None = None) -> list[dict]:
    """Wide (one column per year) -> long. Year columns are found by header, not by
    position, because the files differ: one carries a single year, others carry five,
    and the oldest carry none at all."""
    delim = ";" if text.splitlines()[0].count(";") > text.splitlines()[0].count(",") else ","
    rows = list(csv.reader(io.StringIO(text), delimiter=delim))
    if not rows:
        return []
    head = rows[0]
    ycols = {i: int(c.strip()) for i, c in enumerate(head)
             if YEAR.match((c or "").strip())}
    # a YYYY/YY header is a change column: keep it, but never under the level's metric
    for i, c in enumerate(head):
        m = YOY.match((c or "").strip())
        if m:
            ycols[i] = int(m.group(1))
            metric, unit = "selling_pct_change", "%"
    if not ycols:
        # MITJANA-style file: the year lives in the file name, and the value column is
        # whichever one is neither the district nor the barri.
        fy = FILE_YEAR.search(fname)
        if fy and len(head) >= 3:
            ycols = {2: int(fy.group(1))}
        else:
            return []
    out = []
    for r in rows[1:]:
        if len(r) < 2:
            continue
        dte, barri = (r[0] or "").strip(), (r[1] or "").strip()
        if not barri:                                   # the BARCELONA total row
            codi, nom, scope = 0, "Barcelona", "city"
            distr = 0
        else:
            m = BARRI.match(barri)
            if not m:
                continue
            codi, nom, scope = int(m.group(1)), m.group(2), "barri"
            distr = int(dte) if dte.isdigit() else 0
        for i, year in ycols.items():
            if i >= len(r):
                continue
            val = N.to_number(r[i])
            if val is None:
                continue
            lo, hi = PLAUSIBLE.get(metric, (float("-inf"), float("inf")))
            if not lo <= float(val) <= hi:
                if rejected is not None:
                    rejected.append((dataset, metric, year, float(val)))
                continue
            out.append(dict(
                series_key=f"{dataset}|{codi}|{year}|{metric}",
                dataset=dataset, metric=metric, unit=unit,
                codi_barri=codi, nom_barri=nom, codi_districte=distr,
                year=year, value=float(val), n=None, scope=scope,
                provider=provider, source_url=url, harvested_at=now))
    return out


def rent_rows(now: str) -> list[dict]:
    """INCASOL registered contract rents for Barcelona city. `habitatges` is the number
    of contracts the average is built on, so it rides along as n: a mean over 7 contracts
    and a mean over 7,000 must not read the same on a chart."""
    import json
    url = f"{SOCRATA_RENT}?codi_territorial={BCN_INE}&$limit=5000"
    data = json.loads(get(url))
    out = []
    for r in data:
        try:
            year = int(r["any"])
            val = float(r["renda"])
        except (KeyError, TypeError, ValueError):
            continue
        period = (r.get("periode") or "").strip()
        if period and "gener-desembre" not in period:      # keep the annual figure only
            continue
        n = r.get("habitatges")
        out.append(dict(
            series_key=f"incasol|0|{year}|rent_eur_month",
            dataset="incasol_fianzas", metric="rent_eur_month", unit="EUR/month",
            codi_barri=0, nom_barri="Barcelona", codi_districte=0,
            year=year, value=val, n=int(n) if n and str(n).isdigit() else None,
            scope="municipality", provider="INCASOL, Generalitat de Catalunya",
            source_url=url, harvested_at=now))
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--write", action="store_true")
    a = ap.parse_args()
    now = dt.datetime.now().astimezone().isoformat(timespec="seconds")

    rows: list[dict] = []
    rejected: list = []
    for pkg, (metric, unit, provider) in DATASETS.items():
        try:
            res = resources(pkg)
        except Exception as e:
            print(f"  {pkg}: package lookup failed ({e})")
            continue
        got = 0
        for name, url in res:
            try:
                parsed = parse_csv(decode(get(url)), pkg, metric, unit, provider, url,
                                   now, fname=name, rejected=rejected)
            except Exception as e:
                print(f"    {name}: {type(e).__name__} {e}")
                continue
            rows.extend(parsed)
            got += len(parsed)
        print(f"  {pkg:<22} {metric:<20} {len(res)} file(s)  {got:,} rows")

    try:
        r = rent_rows(now)
        rows.extend(r)
        print(f"  {'incasol_fianzas':<22} {'rent_eur_month':<20} {len(r):,} rows")
    except Exception as e:
        print(f"  incasol: {type(e).__name__} {e}")

    if not rows:
        print("nothing parsed")
        sys.exit(1)

    uniq = {r["series_key"]: r for r in rows}
    print(f"\ntotal {len(rows):,} rows, {len(uniq):,} unique series keys")
    yrs = sorted({r["year"] for r in uniq.values()})
    print(f"years {yrs[0]}-{yrs[-1]}   barris {len({r['codi_barri'] for r in uniq.values()})}")
    for m in sorted({r["metric"] for r in uniq.values()}):
        sel = [r for r in uniq.values() if r["metric"] == m]
        ys = sorted({r["year"] for r in sel})
        print(f"  {m:<20} {len(sel):>5} rows  {ys[0]}-{ys[-1]}")

    if rejected:
        print(f"\nREJECTED {len(rejected)} values outside their metric's plausible range:")
        for ds, m, y, v in rejected[:10]:
            print(f"  {ds} {m} {y} = {v:,.1f}")

    if not a.write:
        print("\nDRY RUN. Nothing written. Re-run with --write.")
        return

    # REBUILT, never patched. This table is fully derived from public files, so the
    # source of truth is upstream and a rebuild is always safe. It also closes a trap:
    # series_key carries the metric, so correcting a mislabelled series CHANGES the key,
    # and a merge_insert would leave the wrong rows behind untouched while the run
    # reported success. Three series were mislabelled on the first pass; a merge would
    # have left all three in place.
    db = lancedb.connect(LAKE)
    data = pa.Table.from_pylist(list(uniq.values()), schema=SCHEMA)
    names = getattr(db.list_tables(), "tables", db.list_tables())
    mode = "overwrite" if DST in names else "create"
    tbl = db.create_table(DST, data=data, mode="overwrite") if mode == "overwrite" \
        else db.create_table(DST, data=data)
    print(f"\n{DST}: {tbl.count_rows():,} rows ({mode})")


if __name__ == "__main__":
    main()
