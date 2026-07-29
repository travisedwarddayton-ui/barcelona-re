#!/usr/bin/env python3
"""Stage 2: fetch every manifest file to the USB SSD.

Straight to /mnt/coldtier. The raw files never touch NVMe, because
/mnt/projects is at 89% and / is at 58%, and a few hundred CSVs plus their
history is not what that space is for.

Idempotent and resumable: a file already on disk with a non-zero size is
skipped, so re-running after an interruption costs only the missing files.
Failures are recorded rather than raised, so one dead resource cannot abort a
300 file run.
"""
from __future__ import annotations

import json
import pathlib
import sys
import time
import urllib.error
import urllib.request

COLD = pathlib.Path("/mnt/coldtier/barcelona-re")
RAW = COLD / "raw"
MANIFEST = COLD / "manifest.json"
REPORT = COLD / "download_report.json"

UA = {"User-Agent": "Mozilla/5.0 (barcelona-re ETL; contact travis.dayton@realtimedata.ai)"}
RETRIES = 3


def fetch(url: str, dest: pathlib.Path) -> tuple[bool, str]:
    for attempt in range(1, RETRIES + 1):
        try:
            req = urllib.request.Request(url, headers=UA)
            with urllib.request.urlopen(req, timeout=180) as r:
                data = r.read()
            if not data:
                return False, "empty response"
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_bytes(data)
            return True, f"{len(data)} bytes"
        except urllib.error.HTTPError as e:
            if e.code in (404, 403):
                return False, f"HTTP {e.code}"
            time.sleep(2 * attempt)
        except Exception as e:
            if attempt == RETRIES:
                return False, f"{type(e).__name__}: {e}"
            time.sleep(2 * attempt)
    return False, "retries exhausted"


def main() -> None:
    manifest = json.loads(MANIFEST.read_text())
    todo = [(m["domain"], m["package"], f) for m in manifest for f in m["files"]]
    print(f"{len(todo)} files across {len(manifest)} packages\n")

    ok = skip = fail = 0
    failures = []
    for i, (domain, pkg, f) in enumerate(todo, 1):
        ext = {"CSV": "csv", "JSON": "json", "GEOJSON": "geojson"}[f["format"]]
        safe = "".join(c if c.isalnum() or c in "._-" else "_" for c in f["name"])[:90]
        dest = RAW / domain / pkg / f"{safe}.{ext}"
        if dest.exists() and dest.stat().st_size > 0:
            skip += 1
            continue
        good, msg = fetch(f["url"], dest)
        if good:
            ok += 1
        else:
            fail += 1
            failures.append({"package": pkg, "name": f["name"], "url": f["url"], "why": msg})
        if i % 25 == 0 or i == len(todo):
            print(f"  {i}/{len(todo)}  ok {ok}  skipped {skip}  failed {fail}", flush=True)

    REPORT.write_text(json.dumps(
        {"ok": ok, "skipped": skip, "failed": fail, "failures": failures},
        indent=1, ensure_ascii=False))

    size = sum(p.stat().st_size for p in RAW.rglob("*") if p.is_file())
    print(f"\ndownloaded {ok} | already present {skip} | failed {fail}")
    print(f"raw corpus on USB SSD: {size/1e6:.1f} MB at {RAW}")
    if failures:
        print(f"\nfirst failures ({len(failures)} total):")
        for f in failures[:8]:
            print(f"  {f['package'][:40]:<42} {f['why']}")


if __name__ == "__main__":
    sys.exit(main())
