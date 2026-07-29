#!/usr/bin/env python3
"""Image capture: thumbnail, exact hash, perceptual hash.

Two hashes because they answer different questions.

  sha256  exact bytes. Catches the same file syndicated across portals, which
          is the common case when one agency feeds five platforms.
  dHash   64-bit difference hash. Survives re-encoding, watermarking and
          resizing, which is what portals actually do to uploaded photos.

dHash is implemented here rather than pulled from `imagehash`, whose pHash
needs scipy. Sixteen lines against a 90MB dependency on a disk at 89 percent is
not a close call, and dHash outperforms pHash for near duplicate photo matching
anyway.

Thumbnails, not originals: measured, ~45k observations x 20 photos at full
resolution is ~225GB against 101GB free. At 256px it is ~18GB.
"""
from __future__ import annotations

import hashlib
import io

import numpy as np
from PIL import Image

THUMB_EDGE = 256
JPEG_QUALITY = 80


def dhash(img: Image.Image, size: int = 8) -> str:
    """Row-wise difference hash, returned as 16 hex chars."""
    g = img.convert("L").resize((size + 1, size), Image.Resampling.LANCZOS)
    a = np.asarray(g, dtype=np.int16)
    bits = (a[:, 1:] > a[:, :-1]).flatten()
    v = 0
    for b in bits:
        v = (v << 1) | int(b)
    return f"{v:016x}"


def hamming(a: str, b: str) -> int:
    return bin(int(a, 16) ^ int(b, 16)).count("1")


def thumbnail(img: Image.Image, edge: int = THUMB_EDGE) -> bytes:
    im = img.convert("RGB")
    im.thumbnail((edge, edge), Image.Resampling.LANCZOS)
    buf = io.BytesIO()
    im.save(buf, format="JPEG", quality=JPEG_QUALITY, optimize=True)
    return buf.getvalue()


def process(raw: bytes) -> tuple[bytes, str, str] | None:
    """(thumbnail_jpeg, dhash_hex, sha256_hex) or None if it will not decode."""
    try:
        img = Image.open(io.BytesIO(raw))
        img.load()
    except Exception:
        return None
    if min(img.size) < 32:
        return None
    try:
        return thumbnail(img), dhash(img), hashlib.sha256(raw).hexdigest()
    except Exception:
        return None


def attach(row: dict, fetcher, max_images: int = 6) -> dict:
    """Fetch this row's images, store thumbnails and both hashes in place."""
    thumbs, dhashes, shas = [], [], []
    for url in (row.get("image_urls") or [])[:max_images]:
        raw = fetcher.get_bytes(url)
        if not raw:
            continue
        got = process(raw)
        if not got:
            continue
        thumb, dh, sha = got
        thumbs.append(thumb)
        dhashes.append(dh)
        shas.append(sha)
    row["images"] = thumbs
    row["image_hashes"] = dhashes
    row["image_sha256"] = shas
    row["image_count"] = len(thumbs)
    return row
