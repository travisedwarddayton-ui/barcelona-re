#!/usr/bin/env python3
"""Stage 4: merge every domain into one barri-grain master table.

This is the join that makes the corpus usable: 1.45M tidy facts across cadastre,
income, demographics and notarial records, collapsed to one row per barri with
the measures an investor actually decides on.

The important correction it encodes: the earlier mockup declared price "not
connected". That was wrong. `Valor_cadastral_unitari_€/m2` is published free,
per census section, to 2026. Cadastral value is not market price, it sits well
below it, but it is a real, current, spatially granular value-per-m2 series and
it gives the second axis the whole quadrant design needed.

Census-section measures are averaged up to barri. That is an unweighted mean
over sections, which is fine for a value-per-m2 rate and is stated here rather
than hidden, since a dwelling-weighted mean would be better and needs a
dwelling count per section to compute.
"""
from __future__ import annotations

import datetime as dt
import pathlib

import lancedb
import pyarrow as pa
import sys
sys.path.insert(0, "/mnt/projects/Deathstar-Lakehouse")   # lakehouse.py lives here
from lakehouse import sql            # noqa: E402

LAKE = pathlib.Path("/mnt/projects/Deathstar-Lakehouse/lance/Bartholdi")
DST = "re_barri_master"

SCHEMA = pa.schema([
    ("codi_barri", pa.int32()),
    ("nom_barri", pa.string()),
    ("nom_districte", pa.string()),
    # demand
    ("tx_recent_12m", pa.int32()),
    ("tx_prior_12m", pa.int32()),
    ("tx_delta_pct", pa.float64()),
    ("regime", pa.string()),
    ("office_share_pct", pa.float64()),
    # value
    ("cadastral_eur_m2", pa.float64()),
    ("land_eur_m2", pa.float64()),
    ("cadastral_year", pa.int32()),
    # stock
    ("avg_dwelling_m2", pa.float64()),
    ("avg_building_age", pa.float64()),
    # people
    ("income_mean_eur", pa.float64()),
    ("income_median_eur", pa.float64()),
    ("gini", pa.float64()),
    ("income_year", pa.int32()),
    # tourist pressure
    ("hut_licences", pa.int32()),
    ("hut_places", pa.float64()),
    ("hut_per_1k_tx", pa.float64()),
    ("computed_at", pa.string()),
])

# metric -> (output column, dataset filter). Latest year wins.
METRICS = [
    ("Valor_cadastral_unitari_€/m2", "cadastral_eur_m2", "est-cadastre-habitatges-valor-cadastral"),
    ("Valor_sòl_unitari_€/m2",       "land_eur_m2",      "est-cadastre-habitatges-valor-cadastral"),
    ("Sup_mitjana_m2",               "avg_dwelling_m2",  "est-cadastre-habitatges-superficie-mitjana"),
    ("Edat_mitjana",                 "avg_building_age", "est-cadastre-habitatges-edat-mitjana"),
    ("Mitjana_Renda_€",              "income_mean_eur",  "atles-renda-mitjana"),
    ("Mediana_Renda_€",              "income_median_eur", "atles-renda-mediana"),
    ("Index_Gini",                   "gini",             "atles-renda-index-gini"),
]


def latest_by_barri(metric: str, dataset: str) -> dict[int, tuple[float, int]]:
    q = f"""
    WITH latest AS (
      SELECT max("any") y FROM re_facts WHERE metric = '{metric}' AND dataset = '{dataset}'
    )
    SELECT codi_barri, avg(value) v, max("any") y
    FROM re_facts, latest
    WHERE metric = '{metric}' AND dataset = '{dataset}' AND "any" = latest.y
    GROUP BY codi_barri
    """
    df = sql(q, db="Bartholdi").to_pandas()
    return {int(r.codi_barri): (float(r.v), int(r.y)) for r in df.itertuples()}


def main() -> None:
    db = lancedb.connect(LAKE)
    mom = {int(r["codi_barri"]): r
           for r in db.open_table("re_barri_momentum").to_arrow().to_pylist()}

    cols = {}
    for metric, out, ds in METRICS:
        cols[out] = latest_by_barri(metric, ds)
        got = len(cols[out])
        yr = max((y for _, y in cols[out].values()), default=0)
        print(f"  {out:20} {got:>3} barris   latest {yr}")

    hut = {int(r.codi_barri): (int(r.n), float(r.places))
           for r in sql("SELECT codi_barri, count(*) n, sum(places) places "
                        "FROM re_hut GROUP BY 1", db="Bartholdi").to_pandas().itertuples()}
    print(f"  {'hut_licences':20} {len(hut):>3} barris")

    now = dt.datetime.now().astimezone().isoformat(timespec="seconds")
    rows = []
    for code, m in sorted(mom.items()):
        g = lambda col: cols[col].get(code, (None, 0))          # noqa: E731
        cad, cad_y = g("cadastral_eur_m2")
        inc, inc_y = g("income_mean_eur")
        n_hut, places = hut.get(code, (0, 0.0))
        tx = int(m["recent_12m"])
        rows.append(dict(
            codi_barri=code, nom_barri=m["nom_barri"], nom_districte=m["nom_districte"],
            tx_recent_12m=tx, tx_prior_12m=int(m["prior_12m"]),
            tx_delta_pct=float(m["delta_pct"]), regime=m["regime"],
            office_share_pct=round(m["oficina_recent"] / tx * 100, 2) if tx else 0.0,
            cadastral_eur_m2=cad, land_eur_m2=g("land_eur_m2")[0],
            cadastral_year=cad_y,
            avg_dwelling_m2=g("avg_dwelling_m2")[0],
            avg_building_age=g("avg_building_age")[0],
            income_mean_eur=inc, income_median_eur=g("income_median_eur")[0],
            gini=g("gini")[0], income_year=inc_y,
            hut_licences=n_hut, hut_places=places,
            hut_per_1k_tx=round(n_hut / tx * 1000, 1) if tx else 0.0,
            computed_at=now))

    names = db.list_tables()
    names = getattr(names, "tables", names)
    if DST in names:
        tbl = db.open_table(DST)
    else:
        tbl = db.create_table(DST, schema=SCHEMA)
    (tbl.merge_insert("codi_barri").when_matched_update_all()
        .when_not_matched_insert_all().execute(rows))
    print(f"\n{DST}: {tbl.count_rows()} barris, {len(SCHEMA)} columns")


if __name__ == "__main__":
    main()
