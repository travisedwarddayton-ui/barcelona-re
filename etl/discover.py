#!/usr/bin/env python3
"""Stage 1: resolve the universe of free Barcelona real-estate datasets.

Walks the whole Open Data BCN catalogue (555 packages), keeps the ones a
residential-and-office investor working at barri grain would actually use, and
resolves every downloadable CSV to a manifest.

Writes the manifest to the USB SSD, not the NVMe. /mnt/projects is at 89%.

Domains kept, and why each earns its place:
  cadastre    value, surface, age, ownership regime per barri. This is the free
              price-like axis and the "per m2" and "building type" the client
              literally asked for.
  notarial    transaction counts and transmitted surface. The demand signal.
  renda       INE income atlas at CENSUS SECTION, 1068 units. The near-street
              answer.
  turisme     HUT density and tourist intensity. In Barcelona this drives
              residential yield and regulatory risk more than anything else.
  demografia  internal migration, population, household structure. People
              physically moving is the purest leading demand signal there is.
  territori   barri/districte/AEB/section geometry to join everything on.
"""
from __future__ import annotations

import json
import pathlib
import re
import urllib.parse
import urllib.request

API = "https://opendata-ajuntament.barcelona.cat/data/api/3/action/"
COLD = pathlib.Path("/mnt/coldtier/barcelona-re")
MANIFEST = COLD / "manifest.json"

DOMAINS = {
    "cadastre":   r"^est-cadastre-",
    "notarial":   r"notaris_compravendes",
    "renda":      r"^atles-renda|renda-disponible|renda-tributaria",
    "turisme":    r"densitat-huts|habitatges-us-turistic|intensitat-activitat-turistica|afectacions-turistiques",
    "demografia": r"est-demo-|^pad_dom_|est-densitat|est-superficie|taxa-migracio",
    "territori":  r"districtes-barris",
    "mercat":     r"^h2mave|habitatges-2na-ma|est-mercat",
}
# Keep the recent window plus any undated series file (those carry full history).
YEAR = re.compile(r"(?:19|20)\d{2}")   # NON-capturing: findall on a
                                       # capturing group returns the group
KEEP_FROM = 2015


def api(ep: str, **kw):
    url = API + ep + "?" + urllib.parse.urlencode(kw)
    with urllib.request.urlopen(url, timeout=90) as r:
        return json.load(r)["result"]


def classify(name: str) -> str | None:
    for domain, pat in DOMAINS.items():
        if re.search(pat, name, re.I):
            return domain
    return None


def main() -> None:
    COLD.mkdir(parents=True, exist_ok=True)
    names = api("package_list")
    targets = [(n, d) for n in names if (d := classify(n))]
    print(f"catalogue {len(names)} packages -> {len(targets)} in scope\n")

    manifest, skipped = [], 0
    for name, domain in sorted(targets):
        try:
            pkg = api("package_show", id=name)
        except Exception as e:
            print(f"  !! {name}: {type(e).__name__}")
            continue
        files = []
        for res in pkg.get("resources", []):
            fmt = (res.get("format") or "").upper()
            if fmt not in ("CSV", "JSON", "GEOJSON"):
                continue
            rname = res.get("name") or res.get("id")
            years = [int(y) for y in YEAR.findall(rname)]
            if years and max(years) < KEEP_FROM:
                skipped += 1
                continue
            files.append({
                "resource_id": res["id"], "name": rname, "format": fmt,
                "url": res["url"],
                "year": max(years) if years else None,
            })
        if files:
            manifest.append({
                "package": name, "domain": domain,
                "title": (pkg.get("title") or "")[:140],
                "n_files": len(files), "files": files,
            })
            print(f"  [{domain:10}] {name[:46]:<48} {len(files):>3} files")

    MANIFEST.write_text(json.dumps(manifest, indent=1, ensure_ascii=False))
    total = sum(m["n_files"] for m in manifest)
    print(f"\npackages kept {len(manifest)} | files {total} | pre-{KEEP_FROM} skipped {skipped}")
    by = {}
    for m in manifest:
        by[m["domain"]] = by.get(m["domain"], 0) + m["n_files"]
    for d, n in sorted(by.items(), key=lambda x: -x[1]):
        print(f"  {d:12} {n:>4} files")
    print(f"\nmanifest -> {MANIFEST}")


if __name__ == "__main__":
    main()
