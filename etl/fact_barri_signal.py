#!/usr/bin/env python3
"""Fit stage 2: the barri panel as a TIME SERIES.

re_barri_master was a single current snapshot. His own word is "evolution of
pricing", which is temporal, so the analytical fact has to carry a period.

Grain: one row per (barri, year). This pivots the ~1.45M long facts in re_facts
down to the handful of measures an investor reads, across every year each source
publishes, and joins the annual transaction count beside them. Yearly, because
cadastre and income are annual; the monthly transaction detail stays in
re_transactions as its own finer fact.

Everything traces to re_facts (which records source + dataset per value) and
re_transactions. Averages over census sections are unweighted means of a
per-m2 rate, stated rather than hidden.

Writes re_fact_barri_signal, additive, keyed (barri, year).
"""
from __future__ import annotations

import datetime as dt
import pathlib
import sys

import lancedb
import pyarrow as pa

sys.path.insert(0, "/mnt/projects/Deathstar-Lakehouse")
from lakehouse import sql                                    # noqa: E402

LAKE = pathlib.Path("/mnt/projects/Deathstar-Lakehouse/lance/Bartholdi")
DST = "re_fact_barri_signal"

# metric, dataset, output column. Each averaged over sections, per (barri, year).
MEASURES = [
    ("Valor_cadastral_unitari_€/m2", "est-cadastre-habitatges-valor-cadastral", "cadastral_eur_m2"),
    ("Valor_sòl_unitari_€/m2",       "est-cadastre-habitatges-valor-cadastral", "land_eur_m2"),
    ("Sup_mitjana_m2",               "est-cadastre-habitatges-superficie-mitjana", "avg_dwelling_m2"),
    ("Edat_mitjana",                 "est-cadastre-habitatges-edat-mitjana", "avg_building_age"),
    ("Mitjana_Renda_€",              "atles-renda-mitjana", "income_mean_eur"),
    ("Mediana_Renda_€",              "atles-renda-mediana", "income_median_eur"),
    ("Index_Gini",                   "atles-renda-index-gini", "gini"),
]

SCHEMA = pa.schema([
    ("signal_key", pa.string()),         # codi_barri|year
    ("codi_barri", pa.int32()),
    ("nom_barri", pa.string()),
    ("nom_districte", pa.string()),
    ("year", pa.int32()),
    ("cadastral_eur_m2", pa.float64()),
    ("land_eur_m2", pa.float64()),
    ("avg_dwelling_m2", pa.float64()),
    ("avg_building_age", pa.float64()),
    ("income_mean_eur", pa.float64()),
    ("income_median_eur", pa.float64()),
    ("gini", pa.float64()),
    ("tx_residencial", pa.int32()),
    ("tx_oficina", pa.int32()),
    ("computed_at", pa.string()),
])


def main() -> None:
    db = lancedb.connect(LAKE)

    # cell[(barri, year)][col] = value
    cell: dict[tuple, dict] = {}
    names: dict[int, tuple] = {}
    for metric, ds, col in MEASURES:
        df = sql(f"""
            SELECT codi_barri, "any" y, any_value(nom_barri) nb,
                   any_value(nom_districte) nd, avg(value) v
            FROM re_facts
            WHERE metric = '{metric}' AND dataset = '{ds}' AND codi_barri > 0
            GROUP BY codi_barri, "any" """, db="Bartholdi").to_pandas()
        for r in df.itertuples():
            k = (int(r.codi_barri), int(r.y))
            cell.setdefault(k, {})[col] = float(r.v)
            names[int(r.codi_barri)] = (r.nb, r.nd)
        print(f"  {col:20} {df.y.min()}-{df.y.max()}  {len(df):>4} (barri,year) cells")

    tx = sql("""SELECT codi_barri, "any" y,
                   sum(CASE WHEN tipologia_desc='Residencial' THEN nombre ELSE 0 END) res,
                   sum(CASE WHEN tipologia_desc='Oficina' THEN nombre ELSE 0 END) ofi
                FROM re_transactions WHERE codi_barri > 0 GROUP BY codi_barri, "any" """,
             db="Bartholdi").to_pandas()
    import math
    safe = lambda v: int(v) if v is not None and not math.isnan(v) else 0  # noqa: E731
    for r in tx.itertuples():
        k = (int(r.codi_barri), int(r.y))
        cell.setdefault(k, {})
        cell[k]["tx_residencial"] = safe(r.res)
        cell[k]["tx_oficina"] = safe(r.ofi)
    print(f"  transactions         {tx.y.min()}-{tx.y.max()}")

    now = dt.datetime.now().astimezone().isoformat(timespec="seconds")
    num = ["cadastral_eur_m2", "land_eur_m2", "avg_dwelling_m2", "avg_building_age",
           "income_mean_eur", "income_median_eur", "gini"]
    rows = []
    for (barri, year), m in sorted(cell.items()):
        nb, nd = names.get(barri, ("", ""))
        rows.append(dict(
            signal_key=f"{barri}|{year}", codi_barri=barri, nom_barri=nb,
            nom_districte=nd, year=year,
            **{c: m.get(c) for c in num},
            tx_residencial=m.get("tx_residencial"), tx_oficina=m.get("tx_oficina"),
            computed_at=now))

    tbls = db.list_tables(); tbls = getattr(tbls, "tables", tbls)
    tbl = db.open_table(DST) if DST in tbls else db.create_table(DST, schema=SCHEMA)
    (tbl.merge_insert("signal_key").when_matched_update_all()
        .when_not_matched_insert_all().execute(rows))

    yrs = sorted({y for _, y in cell})
    print(f"\n{DST}: {tbl.count_rows()} rows | "
          f"{len({b for b, _ in cell})} barris x years {yrs[0]}-{yrs[-1]}")


if __name__ == "__main__":
    main()
