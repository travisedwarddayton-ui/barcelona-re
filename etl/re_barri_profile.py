#!/usr/bin/env python3
"""Semantic layer over the Barcelona barri market data.

Composes a natural-language profile per barri from the REAL numbers, then embeds
it so the market can be queried in words rather than SQL: "quiet residential
barris where activity is picking up", "office heavy areas that are cooling".

Model   Qwen/Qwen3-Embedding-8B, native 4096-d, truncated to 2048 and
        renormalised. Qwen3-Embedding is trained with Matryoshka representation
        learning, so a truncated prefix is a valid embedding rather than a
        mutilated one. 2048 by instruction.
Device  CPU, explicitly. The 4090 is hosting an app; nothing here touches it.

Run:
    /mnt/projects/dev/hivemind/.venv/bin/python etl/re_barri_profile.py
"""
from __future__ import annotations

import datetime as dt
import os
import pathlib

os.environ.setdefault("HF_HOME", "/mnt/projects/cache/huggingface")
os.environ["CUDA_VISIBLE_DEVICES"] = ""          # hard guarantee: no GPU

import lancedb
import numpy as np
import pyarrow as pa
import torch

torch.set_num_threads(12)                        # leave headroom for live services

from sentence_transformers import SentenceTransformer

LAKE = pathlib.Path("/mnt/projects/Deathstar-Lakehouse/lance/Bartholdi")
DST = "re_barri_profile"
MODEL_ID = "Qwen/Qwen3-Embedding-8B"
DIM = 2048

SCHEMA = pa.schema([
    ("barri_key", pa.string()),
    ("codi_barri", pa.int32()),
    ("nom_barri", pa.string()),
    ("nom_districte", pa.string()),
    ("profile", pa.string()),
    ("regime", pa.string()),
    ("delta_pct", pa.float64()),
    ("recent_12m", pa.int32()),
    ("office_share_pct", pa.float64()),
    ("vector", pa.list_(pa.float32(), DIM)),
    ("model", pa.string()),
    ("dim", pa.int32()),
    ("computed_at", pa.string()),
])


def profile_text(r, rank: int, total: int) -> str:
    """Everything a person would say about this barri, from the real figures."""
    share = (r.oficina_recent / r.recent_12m * 100) if r.recent_12m else 0.0
    if not r.trendable:
        trend = ("Transaction volume is too thin to trend honestly, so no direction "
                 "is claimed for this barri.")
    else:
        direction = ("accelerating" if r.delta_pct >= 15 else
                     "cooling" if r.delta_pct <= -15 else "broadly steady")
        trend = (f"Transaction volume is {direction}, {r.delta_pct:+.0f} percent over the "
                 f"last twelve months against the twelve before, moving from {r.prior_12m} "
                 f"to {r.recent_12m} recorded sales. That ranks {rank} of {total} barris "
                 f"on demand momentum.")
    mix = ("almost entirely residential" if share < 2 else
           f"mostly residential with offices at {share:.0f} percent of transactions"
           if share < 10 else
           f"a notable office component at {share:.0f} percent of transactions")
    size = ("a high volume market" if r.recent_12m > 400 else
            "a mid sized market" if r.recent_12m > 150 else
            "a low volume market")
    return (f"{r.nom_barri} is a barri in the {r.nom_districte} district of Barcelona. "
            f"It is {size} with {r.recent_12m} property transactions recorded in the last "
            f"twelve months, {mix}. {trend} "
            f"Demand regime: {r.regime}.")


def main() -> None:
    db = lancedb.connect(LAKE)
    recs = db.open_table("re_barri_momentum").to_arrow().to_pylist()
    recs.sort(key=lambda r: -r["delta_pct"])
    total = len(recs)

    texts, rows = [], []
    now = dt.datetime.now().astimezone().isoformat(timespec="seconds")
    for i, d in enumerate(recs, start=1):
        r = type('R', (), d)
        t = profile_text(r, i, total)
        texts.append(t)
        share = (r.oficina_recent / r.recent_12m * 100) if r.recent_12m else 0.0
        rows.append(dict(
            barri_key=str(int(r.codi_barri)), codi_barri=int(r.codi_barri),
            nom_barri=r.nom_barri, nom_districte=r.nom_districte, profile=t,
            regime=r.regime, delta_pct=float(r.delta_pct),
            recent_12m=int(r.recent_12m), office_share_pct=round(share, 2),
            model=f"{MODEL_ID}@{DIM}", dim=DIM, computed_at=now))

    print(f"loading {MODEL_ID} on CPU (this takes a few minutes) ...")
    m = SentenceTransformer(MODEL_ID, device="cpu",
                            model_kwargs={"torch_dtype": torch.bfloat16})
    print(f"embedding {len(texts)} barri profiles ...")
    v = m.encode(texts, batch_size=4, show_progress_bar=True,
                 convert_to_numpy=True, normalize_embeddings=False)

    # Matryoshka: take the 2048 prefix, then renormalise so cosine stays valid.
    v = np.asarray(v, dtype=np.float32)[:, :DIM]
    v /= np.linalg.norm(v, axis=1, keepdims=True)
    for row, vec in zip(rows, v):
        row["vector"] = vec.tolist()

    names = db.list_tables()
    names = getattr(names, "tables", names)
    tbl = (db.open_table(DST) if DST in names else db.create_table(DST, schema=SCHEMA))
    (tbl.merge_insert("barri_key")
        .when_matched_update_all().when_not_matched_insert_all().execute(rows))

    print(f"\n{DST}: {tbl.count_rows()} rows, {DIM}-d, norms "
          f"{np.linalg.norm(v, axis=1).min():.3f} to {np.linalg.norm(v, axis=1).max():.3f}")


if __name__ == "__main__":
    main()
