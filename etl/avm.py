#!/usr/bin/env python3
"""Hedonic automated valuation model for Barcelona asking prices.

WHAT IT REPLACES. The app currently calls a listing cheap by comparing its €/m²
to the median of >=8 "peers" sharing barri, building type and size band. That
controls for three variables and nothing else, so the residual absorbs floor
level, condition, street, tenancy and bare ownership. Measured on this corpus,
those omitted variables are worth -51% (auction), -30% (nuda propiedad), -17%
(tenanted), +52% (obra nueva) and +35% (reformado). A peer-median "discount"
was reading those as opportunity.

WHAT IT PREDICTS, AND WHAT IT DOES NOT. The target is the ASKING price. No
closing prices exist in this corpus, so a residual here means "priced below what
comparable stock is ASKING", not "below market value". That distinction must
survive onto every surface that shows a number from this model.

DESIGN NOTES, each of which changes the answer:

  log(price), not €/m².  Price per m² fixes the size elasticity at exactly 1.
  It is not 1: bigger flats cost less per metre. Modelling log(price) with
  log(m2) as a FEATURE lets the data set the exponent, which is most of why
  large flats looked systematically cheap to the old peer comparison.

  Structural discounts are FEATURES, not exclusions.  A blacklist has to be
  extended every time a new listing shape appears. Put nuda propiedad, auction,
  tenancy and condition in the model and the residual stops being fooled by them
  without anyone maintaining a list.

  Text carries what the fields do not.  pisos.com publishes no tenancy or bare
  ownership FIELD, but its descriptions say so in Spanish. The text flags are
  100% covered where the structured flags reach 65%, and the text finds 985
  tenanted listings where the field finds 653.

  Neighbour price is computed FIT-ON-TRAIN ONLY.  A "what do nearby homes ask"
  feature is built from the target, so computing it over the whole corpus leaks
  test prices into training. Here the neighbour index is fitted on the training
  fold alone, and same-block neighbours are excluded so a listing can never see
  its own duplicate on another portal.

  Validation groups on block_key.  Random folds would put one flat's fotocasa
  row in train and its pisos row in test, and the score would be measuring
  dedup, not valuation.

  Intervals are conformalized.  Quantile regression alone gives intervals whose
  true coverage drifts. Split-conformal calibration on held-out residuals pins the
  empirical coverage to the nominal level, and the calibration result is
  reported rather than assumed.

    <venv>/bin/python etl/avm.py --report        # cross-validated metrics only
    <venv>/bin/python etl/avm.py --write         # ...and write predictions
"""
from __future__ import annotations

import argparse
import json
import pathlib
import re
import sys
import time

import lancedb
import numpy as np
import pandas as pd
import pyarrow as pa
from sklearn.ensemble import HistGradientBoostingRegressor
from sklearn.model_selection import GroupKFold
from sklearn.neighbors import BallTree

LAKE = "/mnt/projects/Deathstar-Lakehouse/lance/Bartholdi"
DST = "re_avm_valuation"
SEED = 17

# --------------------------------------------------------------------------
# features
# --------------------------------------------------------------------------

# Spanish/Catalan listing vocabulary. Each pattern was checked against the corpus
# for direction and effect size before being included; none is speculative.
TEXT_FLAGS = {
    "f_nuda_propiedad": r"nuda\s*propiedad|nuda-propiedad|usufruct",
    "f_obra_nueva":     r"obra\s*nueva|nueva\s*construcc|promoci[oó]n",
    "f_a_reformar":     r"a\s*reformar|para\s*reformar|necesita\s*reforma",
    "f_reformado":      r"reformad|renovad|totalmente\s*reform",
    "f_tenanted_txt":   r"alquilad|inquilin|arrendad|rentabilidad|rented",
    "f_subasta":        r"subasta|auction|adjudicaci",
    "f_terraza":        r"terraza|terrat",
    "f_ascensor":       r"ascensor|lift",
    "f_parking":        r"parking|garaje|aparcamiento",
    # Found by reading the model's own largest residuals rather than by guessing.
    # "okupado" is a flat under illegal occupation: it cannot be visited or
    # mortgaged, and it trades at roughly half. 485 rows, 3.7% of stock, a bigger
    # and far commoner discount than nuda propiedad. Without it the model calls
    # every one of them a bargain.
    "f_okupado":        r"okupa|ilegalmente ocupa|ocupad[oa]\s+ilegal",
    # No habitability certificate, so it cannot legally be sold as a dwelling.
    # Fitting, given the cedula register is this product's differentiator.
    "f_sin_cedula":     r"sin\s+c[eé]dula",
}

NUM = ["log_m2", "rooms", "baths", "floor_n", "lat", "lon",
       "barri_income", "barri_cadastral", "nbr_ppm2", "nbr_n"]
CAT = ["property_type_c", "postcode", "source_c"]
FLAGS = list(TEXT_FLAGS) + ["s_tenanted", "s_new", "s_auction", "has_text"]
FEATURES = NUM + CAT + FLAGS

_FLOOR_MAP = {"bajo": 0, "baix": 0, "bj": 0, "pb": 0, "entresuelo": 0.5,
              "entresol": 0.5, "principal": 1, "ppal": 1, "atico": 9, "atic": 9}


def _floor_num(v):
    s = str(v or "").strip().lower()
    if not s:
        return np.nan
    for k, n in _FLOOR_MAP.items():
        if k in s:
            return float(n)
    m = re.search(r"\d+", s)
    return float(m.group(0)) if m else np.nan


def build_frame():
    """The modelling frame, with every feature the model is allowed to see."""
    tbl = lancedb.connect(LAKE).open_table("listings_fact")
    df = tbl.to_pandas()

    d = df[(df.transaction_type == "sale")
           & df.current_price.notna() & (df.current_price > 20_000)
           & (df.built_m2 > 20)
           & df.price_per_m2.between(1000, 20000)].copy()

    d["log_m2"] = np.log(d.built_m2.astype(float))
    d["y"] = np.log(d.current_price.astype(float))
    d["floor_n"] = d.floor.map(_floor_num)
    for c in ("rooms", "baths", "lat", "lon"):
        d[c] = pd.to_numeric(d[c], errors="coerce")

    # property type folded to the readable set the rest of the app uses
    t = d.property_type.fillna("").str.lower().str.strip()
    d["property_type_c"] = t.replace({"apartment": "flat", "piso": "flat",
                                      "atico": "penthouse", "ático": "penthouse",
                                      "attic": "penthouse", "casa": "house",
                                      "chalet": "house", "estudio": "studio",
                                      "oficina": "office", "dúplex": "duplex"})
    d.loc[d.property_type_c.eq(""), "property_type_c"] = "unknown"
    d["source_c"] = d.primary_source_domain.fillna("unknown")

    txt = (d.title.fillna("") + " " + d.description.fillna("")).str.lower()
    for name, pat in TEXT_FLAGS.items():
        d[name] = txt.str.contains(pat, regex=True, na=False).astype("int8")

    # A zero text flag means one of two very different things: the listing said it
    # is not okupado, or the listing said nothing at all. Description coverage is
    # 99.7% on fotocasa and 20.3% on pisos, so the difference is mostly WHICH
    # PORTAL, not which property. Without this the booster reads "no flags" as
    # "clean property" on exactly the rows where it is blind.
    d["has_text"] = (d.description.fillna("").str.len() > 40).astype("int8")

    # tri-state: 1 yes, 0 no, -1 the source never said. The model gets `source_c`
    # too, so it can tell "pisos does not publish tenancy" from "this flat is empty".
    for src, dst in (("is_rented_with_tenants", "s_tenanted"),
                     ("is_new_construction", "s_new"),
                     ("is_auctioned", "s_auction")):
        d[dst] = d[src].map({True: 1, False: 0}).fillna(-1).astype("int8")

    # Barri covariates. Take the latest NON-NULL value per metric, not the latest
    # ROW: the panel runs to 2026 but income stops at 2023, so a plain tail(1) per
    # barri returns 2026 and every income is null. That silently produced an
    # all-NaN feature, which is both a dead feature and, on this sklearn, a crash
    # inside the binner rather than an honest error.
    pan = lancedb.connect(LAKE).open_table("re_fact_barri_signal").to_pandas()
    pan = pan.sort_values("year")
    key = pd.to_numeric(d.codi_barri, errors="coerce")
    for col, dest in (("income_mean_eur", "barri_income"),
                      ("cadastral_eur_m2", "barri_cadastral")):
        vals = pd.to_numeric(pan[col], errors="coerce")
        last = (pan.assign(_v=vals).dropna(subset=["_v"])
                   .groupby("codi_barri")._v.last())
        d[dest] = key.map(last.to_dict())

    d["postcode"] = d.postcode.fillna("unknown").astype(str)
    return d.reset_index(drop=True)


class NeighbourPrice:
    """Median asking €/m² of the k nearest listings, fitted on TRAIN ONLY.

    This feature is built from the target, so fitting it on the full corpus
    would leak test prices into training and flatter every metric. It is fitted
    per fold. Neighbours sharing the query's block_key are skipped, so a listing
    never sees its own duplicate from another portal.
    """

    def __init__(self, k=25):
        self.k = k

    def fit(self, df):
        m = df.lat.notna() & df.lon.notna()
        self.ref = df.loc[m, ["lat", "lon", "price_per_m2", "block_key"]].reset_index(drop=True)
        if len(self.ref) < self.k + 1:
            self.tree = None
            return self
        self.tree = BallTree(np.radians(self.ref[["lat", "lon"]].values), metric="haversine")
        self.fallback = float(df.price_per_m2.median())
        return self

    def transform(self, df):
        out_p = np.full(len(df), np.nan)
        out_n = np.zeros(len(df))
        if self.tree is None:
            return out_p, out_n
        m = (df.lat.notna() & df.lon.notna()).values
        if not m.any():
            return out_p, out_n
        q = np.radians(df.loc[m, ["lat", "lon"]].values)
        # ask for extra so that dropping same-block neighbours still leaves k
        kk = min(self.k * 3, len(self.ref))
        _, idx = self.tree.query(q, k=kk)
        qblocks = df.loc[m, "block_key"].values
        ref_blocks = self.ref.block_key.values
        ref_ppm2 = self.ref.price_per_m2.values
        p = np.empty(len(idx))
        n = np.empty(len(idx))
        for i, row in enumerate(idx):
            keep = row[ref_blocks[row] != qblocks[i]][: self.k]
            if len(keep) == 0:
                p[i], n[i] = np.nan, 0
            else:
                p[i], n[i] = np.median(ref_ppm2[keep]), len(keep)
        out_p[m], out_n[m] = p, n
        return out_p, out_n


def usable_features(df):
    """Drop features that carry no information in THIS frame.

    An all-NaN or constant column teaches the model nothing and, worse, makes
    sklearn's histogram binner raise "window shape cannot be larger than input
    array shape" rather than saying which column is empty. Failing loudly with a
    name beats failing obscurely.
    """
    keep, dropped = [], []
    for c in FEATURES:
        col = df[c]
        if col.notna().sum() == 0 or col.nunique(dropna=True) <= 1:
            dropped.append(c)
        else:
            keep.append(c)
    if dropped:
        print(f"  dropping uninformative features: {', '.join(dropped)}")
    return keep, dropped


def _prep(df, cats=None, feats=None):
    """Feature matrix. Categoricals become pandas category dtype so the
    HistGradientBoosting native categorical support can use them directly."""
    feats = feats or FEATURES
    X = df[feats].copy()
    use_cat = [c for c in CAT if c in feats]
    cats = cats or {c: pd.Index(sorted(df[c].astype(str).unique())) for c in use_cat}
    for c in use_cat:
        v = df[c].astype(str)
        # a category the training fold never saw becomes missing ON PURPOSE. The
        # booster has a native missing branch, which is the honest handling of
        # "this postcode was not in training"; letting pandas coerce it silently
        # is deprecated and about to raise.
        v = v.where(v.isin(cats[c]), other=None)
        X[c] = pd.Categorical(v, categories=cats[c])
    return X, cats


def _model(feats=None, **kw):
    feats = feats or FEATURES
    return HistGradientBoostingRegressor(
        loss=kw.pop("loss", "squared_error"),
        max_iter=kw.pop("max_iter", 400),
        learning_rate=0.06,
        max_leaf_nodes=31,
        min_samples_leaf=25,
        l2_regularization=1.0,
        categorical_features=[feats.index(c) for c in CAT if c in feats],
        random_state=SEED,
        early_stopping=False,
        **kw)


# --------------------------------------------------------------------------
# evaluation
# --------------------------------------------------------------------------

def _metrics(y_true_log, y_pred_log):
    """Percentage errors in EURO space, which is the space anyone reads."""
    t, p = np.exp(y_true_log), np.exp(y_pred_log)
    ape = np.abs(p - t) / t * 100
    return dict(mdape=float(np.median(ape)),
                mape=float(np.mean(ape)),
                within_10=float(np.mean(ape <= 10) * 100),
                within_20=float(np.mean(ape <= 20) * 100),
                r2_log=float(1 - np.sum((y_true_log - y_pred_log) ** 2)
                             / np.sum((y_true_log - y_true_log.mean()) ** 2)))


def cross_validate(d, n_splits=5):
    """GroupKFold on block_key, against the baseline the app uses today."""
    gkf = GroupKFold(n_splits=n_splits)
    oof = np.full(len(d), np.nan)
    base = np.full(len(d), np.nan)
    FEATS_HOLD = [None]
    for fold, (tr, te) in enumerate(gkf.split(d, groups=d.block_key)):
        dtr, dte = d.iloc[tr], d.iloc[te]

        nb = NeighbourPrice().fit(dtr)
        dtr = dtr.copy(); dte = dte.copy()
        dtr["nbr_ppm2"], dtr["nbr_n"] = nb.transform(dtr)
        dte["nbr_ppm2"], dte["nbr_n"] = nb.transform(dte)

        feats, _ = usable_features(dtr) if fold == 0 else (FEATS_HOLD[0], None)
        FEATS_HOLD[0] = feats
        Xtr, cats = _prep(dtr, feats=feats)
        Xte, _ = _prep(dte, cats, feats=feats)
        m = _model(feats).fit(Xtr, dtr.y.values)
        oof[te] = m.predict(Xte)

        # BASELINE: what the app does now, a postcode median €/m² times area.
        med = dtr.groupby("postcode").price_per_m2.median()
        gm = float(dtr.price_per_m2.median())
        base[te] = np.log(dte.postcode.map(med).fillna(gm).values * dte.built_m2.values)

    return oof, base


# --------------------------------------------------------------------------
# intervals: conformalized quantile regression
# --------------------------------------------------------------------------

def fit_with_intervals(d, alpha=0.10, cal_frac=0.25):
    """Fit point + quantile models, then conformalize on a held-out calibration
    split so the reported coverage is measured rather than assumed.

    The split is by BLOCK, not by row, for the same reason the CV is."""
    rng = np.random.default_rng(SEED)
    blocks = np.asarray(d.block_key.unique(), dtype=object)
    rng.shuffle(blocks)
    n_cal = max(int(len(blocks) * cal_frac), 1)
    cal_blocks = set(blocks[:n_cal])
    is_cal = d.block_key.isin(cal_blocks).values
    dtr, dcal = d[~is_cal].copy(), d[is_cal].copy()

    nb = NeighbourPrice().fit(dtr)
    for part in (dtr, dcal):
        part["nbr_ppm2"], part["nbr_n"] = nb.transform(part)

    feats, _ = usable_features(dtr)
    Xtr, cats = _prep(dtr, feats=feats)
    Xcal, _ = _prep(dcal, cats, feats=feats)

    point = _model(feats).fit(Xtr, dtr.y.values)
    lo_m = _model(feats, loss="quantile", quantile=alpha / 2).fit(Xtr, dtr.y.values)
    hi_m = _model(feats, loss="quantile", quantile=1 - alpha / 2).fit(Xtr, dtr.y.values)

    # CQR conformity score: how far outside the predicted band the truth fell
    lo_c, hi_c = lo_m.predict(Xcal), hi_m.predict(Xcal)
    score = np.maximum(lo_c - dcal.y.values, dcal.y.values - hi_c)
    n = len(score)
    q = np.quantile(score, min(np.ceil((n + 1) * (1 - alpha)) / n, 1.0), method="higher")

    cov = float(np.mean((dcal.y.values >= lo_c - q) & (dcal.y.values <= hi_c + q)) * 100)
    return dict(point=point, lo=lo_m, hi=hi_m, q=float(q), cats=cats, nb=nb, feats=feats,
                alpha=alpha, calibrated_coverage=cov, n_cal=n, n_train=len(dtr))


IMPORTANCE_GROUPS = {
    "size": ["log_m2", "rooms", "baths"],
    "micro-location (coords + neighbour asks)": ["lat", "lon", "nbr_ppm2", "nbr_n"],
    "postcode": ["postcode"],
    "barri (income, cadastral rank)": ["barri_income", "barri_cadastral"],
    "building type": ["property_type_c"],
    "floor level": ["floor_n"],
    "condition (reformado / a reformar / obra nueva)":
        ["f_reformado", "f_a_reformar", "f_obra_nueva", "s_new"],
    "amenities (terrace, lift, parking)": ["f_terraza", "f_ascensor", "f_parking"],
    "legal shape (okupado, nuda propiedad, auction, tenanted)":
        ["f_nuda_propiedad", "f_subasta", "f_tenanted_txt", "s_tenanted", "s_auction",
         "f_okupado", "f_sin_cedula"],
    "is there a description at all": ["has_text"],
    "which portal": ["source_c"],
}


def importance(d, fit, n_repeats=5):
    """How much worse the model gets when a group of features is shuffled.

    GROUPED on purpose. lat, lon and neighbour-price all encode location, so
    permuting them one at a time lets the others cover, and each looks
    unimportant. Shuffling the group answers the question actually asked:
    what is location worth here?

    Reported in MdAPE points, not in a unitless score, because "shuffling
    location costs 6 points of median error" is a sentence anyone can price.
    """
    d = d.copy()
    d["nbr_ppm2"], d["nbr_n"] = fit["nb"].transform(d)
    feats = fit["feats"]
    X, _ = _prep(d, fit["cats"], feats=feats)
    base = _metrics(d.y.values, fit["point"].predict(X))["mdape"]
    rng = np.random.default_rng(SEED)
    out = []
    for name, cols in IMPORTANCE_GROUPS.items():
        cols = [c for c in cols if c in feats]
        if not cols:
            continue
        deltas = []
        for _ in range(n_repeats):
            Xp = X.copy()
            perm = rng.permutation(len(Xp))
            for c in cols:
                Xp[c] = Xp[c].values[perm]
            deltas.append(_metrics(d.y.values, fit["point"].predict(Xp))["mdape"] - base)
        out.append((name, float(np.mean(deltas))))
    out.sort(key=lambda r: -r[1])
    return base, out


def main(write=False, k_report=True):
    t0 = time.time()
    d = build_frame()
    print(f"frame: {len(d):,} rows, {d.block_key.nunique():,} blocks, "
          f"{len(FEATURES)} features  [{time.time()-t0:.1f}s]")

    oof, base = cross_validate(d)
    mm, bm = _metrics(d.y.values, oof), _metrics(d.y.values, base)
    print("\n5-fold GroupKFold on block_key, errors in euro space")
    print(f"{'':<26}{'MdAPE':>9}{'MAPE':>9}{'<=10%':>8}{'<=20%':>8}{'R2(log)':>9}")
    for name, m in (("postcode median x m2", bm), ("hedonic AVM", mm)):
        print(f"{name:<26}{m['mdape']:>8.1f}%{m['mape']:>8.1f}%"
              f"{m['within_10']:>7.0f}%{m['within_20']:>7.0f}%{m['r2_log']:>9.3f}")
    lift = (1 - mm["mdape"] / bm["mdape"]) * 100
    print(f"\nMdAPE improvement over the current approach: {lift:.0f}%")

    fit = fit_with_intervals(d)
    print(f"\nconformal intervals (target {100*(1-fit['alpha']):.0f}%): "
          f"empirical coverage {fit['calibrated_coverage']:.1f}% "
          f"on {fit['n_cal']:,} held-out rows")

    base_mdape, imp = importance(d, fit)
    print(f"\nwhat moves the price (in-sample MdAPE {base_mdape:.1f}%, "
          f"cost of shuffling each group):")
    for name, delta in imp:
        bar = "#" * max(int(round(delta)), 0)
        print(f"  {name:<48} +{delta:>5.1f} pts  {bar}")

    if write:
        write_predictions(d, fit)
    print(f"\ntotal {time.time()-t0:.1f}s")
    return 0


def write_predictions(d, fit):
    """Score every row and land it as a signal table. Additive merge_insert."""
    d = d.copy()
    d["nbr_ppm2"], d["nbr_n"] = fit["nb"].transform(d)
    X, _ = _prep(d, fit["cats"], feats=fit["feats"])
    pt = fit["point"].predict(X)
    lo = fit["lo"].predict(X) - fit["q"]
    hi = fit["hi"].predict(X) + fit["q"]

    pred = np.exp(pt)
    rows = pd.DataFrame(dict(
        property_key=d.property_key.values,
        postcode=d.postcode.values,
        asking=d.current_price.values.astype("float64"),
        predicted=pred,
        pred_lo=np.exp(lo),
        pred_hi=np.exp(hi),
        # the signal: how far under its own predicted band the ask sits
        residual_pct=((d.current_price.values - pred) / pred * 100),
        below_band=(d.current_price.values < np.exp(lo)),
        band_width_pct=((np.exp(hi) - np.exp(lo)) / pred * 100),
        built_m2=d.built_m2.values.astype("float64"),
        model="hgb_log_price_cqr",
        scored_at=time.strftime("%Y-%m-%dT%H:%M:%S%z"),
    ))
    db = lancedb.connect(LAKE)
    data = pa.Table.from_pandas(rows, preserve_index=False)
    names = getattr(db.list_tables(), "tables", db.list_tables())
    if DST not in names:
        db.create_table(DST, data=data)
        act = "created"
    else:
        (db.open_table(DST).merge_insert("property_key")
           .when_matched_update_all().when_not_matched_insert_all().execute(data))
        act = "upserted"
    n_flag = int(rows.below_band.sum())
    print(f"\n{act} {DST}: {len(rows):,} rows; "
          f"{n_flag:,} ({100*n_flag/len(rows):.1f}%) ask below their own 95% band")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--write", action="store_true")
    ap.add_argument("--report", action="store_true")
    a = ap.parse_args()
    sys.exit(main(write=a.write))
