# The hedonic AVM, and what building it exposed

2026-07-29. `etl/avm.py`, writing `re_avm_valuation` into the Bartholdi tenant.
Catalogued as `signal_avm_value`.

## Why the peer median had to go

The app called a listing cheap by comparing its €/m² to the median of at least
eight peers sharing barri, building type and size band. Three controls, and the
residual absorbed everything else. Measured on this corpus, everything else is
worth a lot:

| listing shape | rows | how far below the city median €/m² |
|---|---|---|
| okupado (illegally occupied) | 138 | 54% |
| auction | 100 | 51% |
| sin cèdula d'habitabilitat | 38 | 40% |
| nuda propiedad | 42 | 30% |
| tenanted | 985 | 16% |

Every one of those was being read as opportunity. An investor spots the first
okupado flat on the "best opportunities" list and stops trusting the product.

## What it does

Target is `log(current_price)` with `log(built_m2)` as a feature, so the size
elasticity is learned rather than fixed at 1. Fixing it at 1 is what €/m²
does, and it is most of why large flats looked systematically cheap.

Gradient boosting (HistGradientBoosting), 25 features: size, coordinates,
postcode, barri income and cadastral rank, building type, floor, a neighbour
asking-price feature, and twelve text flags parsed from title and description.

**Structural discounts are features, not exclusions.** A blacklist needs
extending every time a new listing shape turns up. Modelled, the residual stops
being fooled without anyone maintaining a list.

## Honesty constraints, which are load bearing

**It predicts the ASKING price.** No closing prices exist in this corpus, so a
residual means "priced below what comparable stock is asking", never "below
market value". That sentence has to survive onto every surface that shows one of
these numbers.

**Validation groups on `block_key`.** Random folds would put one flat's fotocasa
row in train and its pisos row in test, and the score would be measuring dedup
rather than valuation.

**The neighbour-price feature is fitted on the training fold only**, with
same-block neighbours excluded. It is built from the target, so fitting it over
the whole corpus would leak test prices into training and flatter every metric.

**Intervals are conformalized**, not merely quantile-regressed, so the coverage
is measured rather than assumed.

## Results

5-fold GroupKFold on `block_key`, errors in euro space:

| | MdAPE | MAPE | ≤10% | ≤20% | R² (log) |
|---|---|---|---|---|---|
| postcode median × m² (what the app does today) | 24.9% | 36.7% | 23% | 42% | 0.725 |
| **hedonic AVM** | **15.0%** | 20.4% | 35% | 63% | **0.907** |

**40% better median error.** Conformal 90% intervals achieve **90.1% empirical
coverage** on 3,135 held-out rows.

### The acid test

| group | peer median calls it | AVM residual |
|---|---|---|
| okupado | 54% cheap | **−0.5%** |
| auction | 51% cheap | **+2.1%** |
| sin cèdula | 40% cheap | **−4.7%** |
| nuda propiedad | 30% cheap | **+1.9%** |
| tenanted | 16% cheap | **+0.8%** |
| clean stock | −1% | +0.6% |

The discounts are now explained rather than sold as opportunity. 250 listings
(1.9%) still fall below their own 90% band; those are the real candidates.

## What moves the price

Grouped permutation importance, in MdAPE points, because "shuffling location
costs 16 points of median error" is a sentence anyone can price. Grouped because
lat, lon and neighbour-price all encode location and permuting them singly lets
the others cover.

| group | cost of shuffling |
|---|---|
| size | +32.7 pts |
| micro-location (coords + neighbour asks) | +16.5 pts |
| barri income and cadastral rank | +3.3 pts |
| postcode | +2.2 pts |
| amenities (terrace, lift, parking) | +1.7 pts |
| condition | +1.3 pts |
| building type | +0.9 pts |
| floor level | +0.8 pts |
| legal shape | +0.8 pts |
| which portal | +0.1 pts |

Two readings worth keeping. **Micro-location at +16.5 only exists because of the
coordinate fix earlier the same day**: lat/lon was 53.9% covered that morning and
is 99.4% now. And **"which portal" at +0.1 is a negative control that passed** —
the model is not exploiting source identity.

Legal shape looks small at +0.8 because okupado is 3.7% of stock and nuda
propiedad 0.3%. Aggregate importance is the wrong lens for a rare, huge effect:
for the rows concerned it is worth half the price.

## Two bugs this work surfaced

**`barri_income` was silently all-NaN.** The panel runs to 2026 but income stops
at 2023, so taking the latest ROW per barri returned 2026 and every value was
null. It now takes the latest non-null value per metric. On this sklearn an
all-NaN feature does not raise a clear error, it fails inside the histogram
binner with "window shape cannot be larger than input array shape", so
`usable_features()` now drops uninformative columns by name and says which.

**Text features are blind on two thirds of pisos.** Description coverage is
99.7% on fotocasa, **20.3% on pisos.com**, 5% on habitaclia. Same parser-parity
shape as the coordinate gap, and now demonstrably more valuable. A `has_text`
feature was added so the booster can tell "this listing says it is not okupado"
from "this listing says nothing", but that is a mitigation, not a fix. Tracked
separately.

Both new flags, `f_okupado` and `f_sin_cedula`, were found by **reading the
model's own largest residuals**, not by guessing vocabulary. That loop is worth
repeating whenever the corpus grows.

## Running it

    /mnt/projects/Deathstar-Lakehouse/.venv/bin/python etl/avm.py --report
    /mnt/projects/Deathstar-Lakehouse/.venv/bin/python etl/avm.py --write

About 16 seconds end to end. scikit-learn was installed into the lakehouse venv,
which is the analytics environment this ETL already runs in.

## Not done yet

* Nothing in the app reads `re_avm_valuation` yet. The ACM page and the
  investment verdict still use the peer median.
* The 90% band is wide, median 86% of the estimate. That is honest for asking
  prices with no condition data beyond text, but it makes "below band" a high
  bar. Narrowing it needs better features, not a smaller alpha.
* No time dimension. Every row is scored against one static market. Once the
  daily crawl has a few weeks, a listing's own price history becomes a feature
  and the residual can be tracked as it moves.
