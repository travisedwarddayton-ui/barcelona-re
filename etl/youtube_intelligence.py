#!/usr/bin/env python3
"""Barcelona agency YouTube channels: metadata and transcripts, into the lakehouse.

WHAT THIS IS FOR. Competing agencies narrate their own stock on video: which streets they
are pushing, how they describe condition, what they lead with on price, which segment they
chase. None of that is in a portal feed. It is the qualitative half of the market that the
listing crawl cannot see.

TRANSCRIPTS COME FROM YOUTUBE, NOT FROM A GPU. YouTube auto-generates captions and yt-dlp
will hand them over without downloading a byte of audio. That is free, needs no model, and
leaves the 4090 alone, which matters because vLLM is currently holding 23.3 of its 24.5 GB
and a whisper run would have to evict the model serving the app. Whisper stays the fallback
for videos that genuinely have no captions, and the table records which route produced each
transcript so the two are never confused.

EXPECT SILENT VIDEOS. These are property reels. A clip that is music over a walkthrough has
no speech, so it has no captions and whisper would invent nothing useful either. Those rows
land with transcript_source='none' rather than being dropped: a channel that markets without
narration is itself a finding, and quietly discarding them would overstate coverage.

    python etl/youtube_intelligence.py --channels casamonarealestatebarcelona --limit 5
    python etl/youtube_intelligence.py --channels a,b --write
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import pathlib
import re
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request

import lancedb
import pyarrow as pa

LAKE = pathlib.Path("/mnt/projects/Deathstar-Lakehouse/lance/Bartholdi")
DST = "youtube_intelligence"
# Spanish and Catalan first: these are Barcelona agencies and the English track is usually
# a machine translation of the Spanish, which is a worse transcript of the same speech.
SUB_LANGS = ["es", "ca", "en"]
UA = ("Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) "
      "Chrome/126.0.0.0 Safari/537.36")

SCHEMA = pa.schema([
    ("video_id",          pa.string()),      # PK
    ("channel_handle",    pa.string()),
    ("channel_name",      pa.string()),
    ("title",             pa.string()),
    ("description",       pa.string()),
    ("upload_date",       pa.string()),      # YYYY-MM-DD
    ("duration_s",        pa.float64()),
    ("view_count",        pa.float64()),
    ("like_count",        pa.float64()),
    ("comment_count",     pa.float64()),
    ("url",               pa.string()),
    ("tags",              pa.list_(pa.string())),
    ("transcript",        pa.string()),
    ("transcript_source", pa.string()),      # youtube_auto | youtube_manual | whisper | none
    ("transcript_lang",   pa.string()),
    ("transcript_chars",  pa.int32()),
    ("harvested_at",      pa.string()),
])


def run(args: list[str], timeout: int = 180) -> subprocess.CompletedProcess:
    return subprocess.run(args, capture_output=True, text=True, timeout=timeout)


def video_ids(handle: str) -> list[str]:
    p = run(["yt-dlp", "--flat-playlist", "--print", "%(id)s",
             f"https://www.youtube.com/@{handle}/videos"], timeout=600)
    return [x.strip() for x in p.stdout.splitlines() if x.strip()]


def json3_to_text(raw: str) -> str:
    """json3 rather than vtt on purpose. Auto-caption VTT carries a rolling window, so the
    same words appear in consecutive cues and a naive join triples the transcript. json3
    gives discrete segments with their own text and no overlap."""
    d = json.loads(raw)
    parts = []
    for ev in d.get("events") or []:
        for seg in ev.get("segs") or []:
            t = seg.get("utf8") or ""
            if t.strip():
                parts.append(t)
    return re.sub(r"\s+", " ", "".join(parts)).strip()


def fetch_caption(url: str, tries: int = 5) -> str | None:
    """Pull a caption track straight off its own URL, with our own backoff.

    yt-dlp's --write-auto-subs hits a separate endpoint that answers 429 from this egress
    (a shared VPN ASN), and it does so AFTER the metadata has downloaded fine. The first
    version of this script took that empty result and wrote transcript_source='none',
    which reads as "this video has no speech" when it actually means "we were refused".
    A transient refusal must never be recorded as a fact about the video.
    """
    for attempt in range(tries):
        req = urllib.request.Request(url, headers={"User-Agent": UA})
        try:
            with urllib.request.urlopen(req, timeout=60) as r:
                return r.read().decode("utf-8", "replace")
        except urllib.error.HTTPError as e:
            if e.code not in (429, 500, 503) or attempt == tries - 1:
                return None
            time.sleep(5 * (2 ** attempt))
        except Exception:
            if attempt == tries - 1:
                return None
            time.sleep(5 * (2 ** attempt))
    return None


def harvest(vid: str, handle: str, now: str, tmp: pathlib.Path) -> dict | None:
    """One yt-dlp call for metadata, then the caption track by direct fetch.

    The info JSON already lists every caption track WITH its url, so asking yt-dlp to
    download subtitles as well doubles the calls to the endpoint that throttles. Reading
    the url out of the metadata and fetching it ourselves is one request we control.
    """
    out = tmp / vid
    run(["yt-dlp", "--skip-download", "--write-info-json",
         "-o", str(out), f"https://www.youtube.com/watch?v={vid}"])
    info_path = out.with_suffix(".info.json")
    if not info_path.exists():
        return None
    info = json.loads(info_path.read_text(encoding="utf-8", errors="replace"))

    auto = info.get("automatic_captions") or {}
    manual = info.get("subtitles") or {}
    # An EMPTY track list is the only honest evidence of a silent video: YouTube generates
    # captions wherever it detects speech, so no tracks means no speech. Tracks present but
    # unfetched is an error, and the two must not share a label.
    transcript, source, lang = "", ("none" if not (auto or manual) else "error"), ""
    for want in SUB_LANGS:
        for cand in (want, f"{want}-orig"):
            track = manual.get(cand) or auto.get(cand)
            if not track:
                continue
            j3 = next((t for t in track if t.get("ext") == "json3" and t.get("url")), None)
            if not j3:
                continue
            raw = fetch_caption(j3["url"])
            if raw is None:
                continue
            try:
                transcript = json3_to_text(raw)
            except Exception:
                continue
            if transcript:
                source = "youtube_manual" if cand in manual else "youtube_auto"
                lang = cand
                break
        if transcript:
            break

    up = info.get("upload_date") or ""
    return dict(
        video_id=vid,
        channel_handle=handle,
        channel_name=info.get("channel") or info.get("uploader") or "",
        title=info.get("title") or "",
        description=(info.get("description") or "")[:8000],
        upload_date=f"{up[:4]}-{up[4:6]}-{up[6:8]}" if len(up) == 8 else "",
        duration_s=float(info.get("duration") or 0) or None,
        view_count=float(info["view_count"]) if info.get("view_count") is not None else None,
        like_count=float(info["like_count"]) if info.get("like_count") is not None else None,
        comment_count=float(info["comment_count"]) if info.get("comment_count") is not None else None,
        url=f"https://www.youtube.com/watch?v={vid}",
        tags=[t for t in (info.get("tags") or []) if t][:40],
        transcript=transcript,
        transcript_source=source,
        transcript_lang=lang,
        transcript_chars=len(transcript),
        harvested_at=now,
    )


def flush(rows: list[dict]) -> int:
    if not rows:
        return 0
    uniq = {r["video_id"]: r for r in rows}
    data = pa.Table.from_pylist(list(uniq.values()), schema=SCHEMA)
    db = lancedb.connect(LAKE)
    names = getattr(db.list_tables(), "tables", db.list_tables())
    if DST not in names:
        db.create_table(DST, data=data)
    else:
        tbl = db.open_table(DST)
        (tbl.merge_insert("video_id").when_matched_update_all()
            .when_not_matched_insert_all().execute(data))
        tbl.optimize(cleanup_older_than=dt.timedelta(minutes=10))
    return len(uniq)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--channels", required=True, help="comma-separated @handles")
    ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--write", action="store_true")
    ap.add_argument("--flush-every", type=int, default=50)
    a = ap.parse_args()
    now = dt.datetime.now().astimezone().isoformat(timespec="seconds")

    handles = [h.strip().lstrip("@") for h in a.channels.split(",") if h.strip()]
    landed, pending, stats = 0, [], {"ok": 0, "failed": 0, "silent": 0}

    with tempfile.TemporaryDirectory(prefix="ytint_") as td:
        tmp = pathlib.Path(td)
        for handle in handles:
            ids = video_ids(handle)
            if a.limit:
                ids = ids[:a.limit]
            print(f"\n@{handle}: {len(ids):,} videos")
            for i, vid in enumerate(ids, 1):
                try:
                    row = harvest(vid, handle, now, tmp)
                except Exception as e:
                    row = None
                    print(f"  [{i:>4}/{len(ids)}] {vid}  ERROR {type(e).__name__}")
                if not row:
                    stats["failed"] += 1
                    continue
                stats["ok"] += 1
                if row["transcript_source"] == "none":
                    stats["silent"] += 1
                pending.append(row)
                if i % 25 == 0 or i == len(ids):
                    print(f"  [{i:>4}/{len(ids)}] ok {stats['ok']}  "
                          f"no-speech {stats['silent']}  failed {stats['failed']}")
                if a.write and len(pending) >= a.flush_every:
                    landed += flush(pending)
                    pending = []
                    print(f"    ... {landed:,} landed")

        if a.write:
            landed += flush(pending)

    print(f"\nharvested {stats['ok']:,}  no-speech {stats['silent']:,}  "
          f"failed {stats['failed']:,}")
    if not a.write:
        print("DRY RUN. Nothing written. Re-run with --write.")
        return
    tbl = lancedb.connect(LAKE).open_table(DST)
    print(f"{DST}: {tbl.count_rows():,} rows ({landed:,} this run)")


if __name__ == "__main__":
    main()
