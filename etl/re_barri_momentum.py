#!/usr/bin/env python3
"""Derive per-barri demand momentum from Bartholdi.re_transactions.

The signal, stated plainly: transaction VOLUME is a demand measure, and it turns
before price does. Price history is lagging and every portal already publishes
it; where buyers and renters are actually moving is not published anywhere, and
that is the part worth paying for.

Method: trailing 12 complete months against the 12 before, per barri, over
Residencial and Oficina only (the client buys individual tenanted residential
plus some offices, explicitly not large offices or data centres).

Honesty rules baked in:
  * The source suppresses small monthly counts as "..". Those are nulls, not
    zeros. A barri whose PRIOR window is thin is marked not-trendable and is
    excluded from ranking rather than shown with a noisy percentage.
  * Regime thresholds are stated, not implied.
  * Nothing here estimates price. This dataset has no price. The price axis
    needs the Generalitat rental registry or a licensed portal feed, and the
    dashboard says so rather than interpolating.
"""
from __future__ import annotations

import datetime as dt
import pathlib

import lancedb
import pandas as pd
import pyarrow as pa

LAKE = pathlib.Path("/mnt/projects/Deathstar-Lakehouse/lance/Bartholdi")
SRC, DST = "re_transactions", "re_barri_momentum"

ASSET_CLASSES = ["Residencial", "Oficina"]
RECENT = (202503, 202602)      # 12 complete months to the latest published month
PRIOR = (202403, 202502)       # the 12 before that
MIN_PRIOR = 12                 # below this the percentage is noise, not signal
ACCEL, COOL = 15.0, -15.0      # regime cut points, in percent

SCHEMA = pa.schema([
    ("barri_key", pa.string()),
    ("codi_barri", pa.int32()),
    ("nom_barri", pa.string()),
    ("nom_districte", pa.string()),
    ("recent_12m", pa.int32()),
    ("prior_12m", pa.int32()),
    ("delta_pct", pa.float64()),
    ("residencial_recent", pa.int32()),
    ("oficina_recent", pa.int32()),
    ("regime", pa.string()),
    ("trendable", pa.bool_()),
    ("suppressed_months", pa.int32()),
    ("window_recent", pa.string()),
    ("window_prior", pa.string()),
    ("computed_at", pa.string()),
])


def main() -> None:
    db = lancedb.connect(LAKE)
    df = db.open_table(SRC).to_pandas()
    df = df[df.tipologia_desc.isin(ASSET_CLASSES)].copy()

    rows = []
    now = dt.datetime.now().astimezone().isoformat(timespec="seconds")
    for (codi, barri, dist), g in df.groupby(["codi_barri", "nom_barri", "nom_districte"]):
        rec = g[(g.ym >= RECENT[0]) & (g.ym <= RECENT[1])]
        pri = g[(g.ym >= PRIOR[0]) & (g.ym <= PRIOR[1])]
        r, p = float(rec.nombre.sum()), float(pri.nombre.sum())
        trendable = p >= MIN_PRIOR
        delta = round((r - p) / p * 100, 1) if p > 0 else 0.0
        regime = ("not enough data" if not trendable
                  else "accelerating" if delta >= ACCEL
                  else "cooling" if delta <= COOL
                  else "steady")
        rows.append(dict(
            barri_key=f"{int(codi)}", codi_barri=int(codi), nom_barri=barri,
            nom_districte=dist, recent_12m=int(r), prior_12m=int(p),
            delta_pct=delta,
            residencial_recent=int(rec[rec.tipologia_desc == "Residencial"].nombre.sum()),
            oficina_recent=int(rec[rec.tipologia_desc == "Oficina"].nombre.sum()),
            regime=regime, trendable=bool(trendable),
            suppressed_months=int(g[(g.ym >= PRIOR[0])].suppressed.sum()),
            window_recent=f"{RECENT[0]} to {RECENT[1]}",
            window_prior=f"{PRIOR[0]} to {PRIOR[1]}",
            computed_at=now,
        ))

    out = pd.DataFrame(rows)
    names = db.list_tables()
    names = getattr(names, "tables", names)
    tbl = (db.open_table(DST) if DST in names else db.create_table(DST, schema=SCHEMA))
    (tbl.merge_insert("barri_key")
        .when_matched_update_all().when_not_matched_insert_all()
        .execute(out.to_dict("records")))

    print(f"{DST}: {tbl.count_rows()} barris")
    print(out.regime.value_counts().to_string())
    print(f"\ntrendable: {int(out.trendable.sum())} of {len(out)}")


if __name__ == "__main__":
    main()
