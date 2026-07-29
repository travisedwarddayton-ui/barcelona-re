#!/usr/bin/env python3
"""Build the Barcelona demand-signal mockup as ONE self-contained offline HTML.

Reads Bartholdi.re_barri_momentum and re_transactions from the lakehouse and the
73 barri polygons, and emits a single file with everything inlined. No network,
no CDN, no fonts to fetch, no backend. It has to open on a laptop at a lunch
table on the Costa Brava with no signal.

Design constraints, all deliberate:
  * LIGHT mode only. It will be read outdoors in August.
  * NO hover dependency. Touch has no hover, so every value a person needs is
    printed on the surface, never gated behind a tooltip.
  * Diverging encoding for a SIGNED measure (demand accelerating vs cooling),
    two hues that read as opposite with a neutral grey midpoint. Navy and gold
    are Bartholdi's own palette and happen to be a valid warm/cool pair.
  * Hero figure in the SANS face, never the serif.
  * A table view, which doubles as accessibility and as proof to a sceptical
    buyer that the numbers are real.
  * The missing price axis is shown as an explicit empty panel, not interpolated.
"""
from __future__ import annotations

import json
import math
import pathlib
import re

import lancedb

LAKE = pathlib.Path("/mnt/projects/Deathstar-Lakehouse/lance/Bartholdi")
GEO = pathlib.Path(__file__).parent / "data" / "barris_raw.json"
OUT = pathlib.Path(__file__).parent / "Barcelona_Demand_Signal.html"

NAVY, NAVY2, GOLD = "#1b2a4a", "#243656", "#d4a843"
OFF, HAIR, GREY = "#f8f8fa", "#e5e7eb", "#6b7280"


# --------------------------------------------------------------------------- geometry
def parse_wkt(w: str) -> list[list[tuple[float, float]]]:
    """POLYGON / MULTIPOLYGON WKT -> list of rings of (lon, lat)."""
    rings = []
    for chunk in re.findall(r"\(\(([^()]*)\)\)|\(([^()]+)\)", w):
        body = chunk[0] or chunk[1]
        pts = []
        for pair in body.split(","):
            parts = pair.strip().split()
            if len(parts) >= 2:
                try:
                    pts.append((float(parts[0]), float(parts[1])))
                except ValueError:
                    pass
        if len(pts) > 3:
            rings.append(pts)
    return rings


def simplify(pts, tol):
    """Radial distance simplification.

    Douglas Peucker is the usual choice, but it DEGENERATES on a closed ring:
    first point equals last, so the base segment has zero length, every
    perpendicular distance computes to zero, and the whole polygon collapses to
    two points. Radial distance has no such base case and is perfectly adequate
    for reading a barri outline at this scale.
    """
    if len(pts) < 4:
        return pts
    out = [pts[0]]
    for p in pts[1:-1]:
        q = out[-1]
        if math.hypot(p[0] - q[0], p[1] - q[1]) >= tol:
            out.append(p)
    out.append(pts[-1])
    return out


# --------------------------------------------------------------------------- colour
def ramp(delta, trendable):
    """Diverging: navy = cooling, neutral grey = flat, gold = accelerating."""
    if not trendable:
        return "#eceef1"
    t = max(-1.0, min(1.0, delta / 40.0))
    if t >= 0:                                   # neutral -> gold
        stops = [(0.0, (233, 235, 239)), (0.5, (232, 208, 150)), (1.0, (198, 150, 40))]
    else:                                        # neutral -> navy
        t = -t
        stops = [(0.0, (233, 235, 239)), (0.5, (124, 141, 173)), (1.0, (27, 42, 74))]
    for (p0, c0), (p1, c1) in zip(stops, stops[1:]):
        if t <= p1:
            f = (t - p0) / (p1 - p0 or 1)
            return "#%02x%02x%02x" % tuple(round(c0[i] + (c1[i] - c0[i]) * f) for i in range(3))
    return "#%02x%02x%02x" % stops[-1][1]


# --------------------------------------------------------------------------- build
def main() -> None:
    db = lancedb.connect(LAKE)
    mom = db.open_table("re_barri_momentum").to_pandas()
    tx = db.open_table("re_transactions").to_pandas()

    geo = json.loads(GEO.read_text())
    by_code = {int(g["codi_barri"]): g for g in geo}

    # project once, over all rings, so every barri shares one frame
    allpts = []
    shapes = {}
    for code, g in by_code.items():
        rings = [simplify(r, 0.00022) for r in parse_wkt(g["geometria_wgs84"])]
        rings = [r for r in rings if len(r) > 3]
        shapes[code] = rings
        for r in rings:
            allpts.extend(r)
    lons = [p[0] for p in allpts]; lats = [p[1] for p in allpts]
    lo0, lo1, la0, la1 = min(lons), max(lons), min(lats), max(lats)
    W, H, PAD = 940, 660, 14
    kx = math.cos(math.radians((la0 + la1) / 2))
    sx = (W - 2 * PAD) / ((lo1 - lo0) * kx)
    sy = (H - 2 * PAD) / (la1 - la0)
    s = min(sx, sy)
    ox = PAD + ((W - 2 * PAD) - (lo1 - lo0) * kx * s) / 2
    oy = PAD + ((H - 2 * PAD) - (la1 - la0) * s) / 2

    def proj(p):
        return (ox + (p[0] - lo0) * kx * s, H - oy - (p[1] - la0) * s)

    m = {int(r.codi_barri): r for r in mom.itertuples()}
    paths = []
    for code, rings in shapes.items():
        r = m.get(code)
        d = " ".join("M" + " L".join(f"{x:.1f},{y:.1f}" for x, y in (proj(pt) for pt in ring)) + "Z"
                     for ring in rings)
        fill = ramp(r.delta_pct if r is not None else 0, bool(r.trendable) if r is not None else False)
        nm = (r.nom_barri if r is not None else by_code[code]["nom_barri"])
        paths.append(f'<path d="{d}" fill="{fill}" stroke="#fff" stroke-width="1" '
                     f'data-code="{code}" data-name="{nm}"><title>{nm}</title></path>')

    trend = mom[mom.trendable].sort_values("delta_pct", ascending=False)
    top = trend.head(8)
    bottom = trend.tail(4).iloc[::-1]
    n_accel = int((mom.regime == "accelerating").sum())

    def rows(frame, cls):
        out = []
        for r in frame.itertuples():
            sign = "+" if r.delta_pct >= 0 else ""
            out.append(
                f'<tr class="{cls}"><td class="b">{r.nom_barri}</td>'
                f'<td class="d">{r.nom_districte}</td>'
                f'<td class="n">{r.prior_12m}</td><td class="n">{r.recent_12m}</td>'
                f'<td class="n chg">{sign}{r.delta_pct:.0f}%</td></tr>')
        return "\n".join(out)

    full = "\n".join(
        f'<tr><td class="b">{r.nom_barri}</td><td class="d">{r.nom_districte}</td>'
        f'<td class="n">{r.prior_12m}</td><td class="n">{r.recent_12m}</td>'
        f'<td class="n">{"+" if r.delta_pct>=0 else ""}{r.delta_pct:.0f}%</td>'
        f'<td class="n">{r.residencial_recent}</td><td class="n">{r.oficina_recent}</td>'
        f'<td class="d">{r.regime}</td></tr>'
        for r in mom.sort_values("delta_pct", ascending=False).itertuples())

    latest = int(tx.ym.max())
    total_recent = int(mom.recent_12m.sum())

    OUT.write_text(TEMPLATE.format(
        navy=NAVY, navy2=NAVY2, gold=GOLD, off=OFF, hair=HAIR, grey=GREY,
        W=W, H=H, paths="\n".join(paths),
        n_accel=n_accel, total_recent=f"{total_recent:,}".replace(",", " "),
        top_rows=rows(top, "up"), bottom_rows=rows(bottom, "dn"),
        full_rows=full, n_trend=int(mom.trendable.sum()),
        latest=f"{latest//100}-{latest%100:02d}",
    ), encoding="utf-8")
    print(f"wrote {OUT}  ({OUT.stat().st_size/1024:.0f} KB, self contained)")


TEMPLATE = """<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Barcelona: where demand is moving</title></head><body>
<style>
:root{{--navy:{navy};--navy2:{navy2};--gold:{gold};--off:{off};--hair:{hair};--grey:{grey};
--sans:"Instrument Sans",system-ui,-apple-system,sans-serif;
--serif:"Instrument Serif",Georgia,serif;}}
*{{box-sizing:border-box}}
html,body{{margin:0;background:#fff;color:var(--navy2);font-family:var(--sans);
-webkit-print-color-adjust:exact;print-color-adjust:exact}}
.wrap{{max-width:1280px;margin:0 auto;padding:26px 30px 40px}}

.head{{display:flex;justify-content:space-between;align-items:flex-start;gap:24px;
border-left:3px solid var(--gold);padding-left:15px;margin-bottom:18px}}
h1{{font-family:var(--serif);font-weight:400;font-size:38px;line-height:1.05;
color:var(--navy);margin:0}}
.sub{{font-size:13px;color:var(--grey);margin:7px 0 0;max-width:70ch;line-height:1.5}}
.vintage{{font-size:11px;color:var(--grey);text-align:right;line-height:1.6;white-space:nowrap}}
.vintage b{{color:var(--navy);font-weight:700}}

.band{{background:var(--navy);color:#fff;padding:14px 20px;display:flex;
align-items:baseline;gap:16px;margin-bottom:22px}}
.band .l{{font-size:11.5px;font-weight:700;letter-spacing:.24em;text-transform:uppercase}}
.band .sep{{color:var(--gold)}}
.band .v{{font-size:12.5px;color:#ffffffcc}}

.grid{{display:grid;grid-template-columns:minmax(0,1fr) 430px;gap:26px;align-items:start}}
.card{{background:var(--off);border:1px solid var(--hair);padding:16px 18px}}
.eyebrow{{font-size:9px;font-weight:700;letter-spacing:.2em;text-transform:uppercase;
color:var(--gold);margin:0 0 10px}}

.hero{{display:flex;align-items:baseline;gap:14px;margin:0 0 4px}}
.hero .fig{{font-family:var(--sans);font-size:54px;font-weight:700;color:var(--navy);
line-height:1}}
.hero .cap{{font-size:14px;color:var(--navy2);line-height:1.35;max-width:24ch}}

table{{width:100%;border-collapse:collapse;font-size:12.5px}}
th{{text-align:left;font-size:9px;letter-spacing:.16em;text-transform:uppercase;
color:var(--grey);font-weight:700;padding:0 8px 7px 0;border-bottom:1px solid var(--hair)}}
td{{padding:7px 8px 7px 0;border-bottom:1px solid var(--hair)}}
td.b{{font-weight:700;color:var(--navy)}}
td.d{{color:var(--grey);font-size:11.5px}}
td.n{{text-align:right;font-variant-numeric:tabular-nums}}
tr.up td.chg{{color:#8a6a12;font-weight:700}}
tr.dn td.chg{{color:var(--navy);font-weight:700}}

.legend{{display:flex;align-items:center;gap:9px;font-size:10.5px;color:var(--grey);
margin-top:10px}}
.legend .sw{{display:flex;height:9px;width:190px}}
.legend .sw i{{flex:1}}

.gap{{border:1px dashed #c9cdd4;background:repeating-linear-gradient(45deg,#fbfbfc,
#fbfbfc 7px,#f4f5f7 7px,#f4f5f7 14px);padding:15px 17px}}
.gap .t{{font-size:13px;font-weight:700;color:var(--navy);margin:0 0 6px}}
.gap p{{font-size:11.5px;line-height:1.55;color:var(--grey);margin:0}}

details{{margin-top:22px}}
summary{{cursor:pointer;font-size:11px;font-weight:700;letter-spacing:.16em;
text-transform:uppercase;color:var(--navy);padding:10px 0;border-top:1px solid var(--hair)}}
.foot{{margin-top:26px;border-top:1px solid var(--hair);padding-top:9px;
display:flex;justify-content:space-between;font-size:9.5px;letter-spacing:.11em;
text-transform:uppercase;color:var(--grey)}}
.foot b{{color:var(--navy);font-weight:700}}
@media(max-width:1080px){{.grid{{grid-template-columns:1fr}}}}
</style>
<div class="wrap">

  <div class="head">
    <div>
      <h1>Where demand is moving</h1>
      <p class="sub">Barcelona, by barri. Transaction volume turns before price does,
      so this shows where buyers are going now rather than what prices did last year.
      Residential and offices only.</p>
    </div>
    <div class="vintage">
      Ajuntament de Barcelona, notarial records<br>
      Latest published month <b>{latest}</b><br>
      12 months to {latest} vs the 12 before<br>
      <b>{n_trend} of 73</b> barris have a trendable base
    </div>
  </div>

  <div class="band">
    <span class="l">Grounded, agentic AI</span><span class="sep">&middot;</span>
    <span class="v">Every number on this page traces to a published source.</span>
  </div>

  <div class="grid">
    <div>
      <div class="card" style="padding:10px 12px">
        <p class="eyebrow">Demand momentum by barri</p>
        <svg viewBox="0 0 {W} {H}" width="100%" style="display:block">{paths}</svg>
        <div class="legend">
          <span>Cooling</span>
          <span class="sw"><i style="background:#1b2a4a"></i><i style="background:#7c8dad"></i>
          <i style="background:#e9ebef"></i><i style="background:#e8d096"></i>
          <i style="background:#c69628"></i></span>
          <span>Accelerating</span>
          <span style="margin-left:auto">Pale grey = base too thin to trend</span>
        </div>
      </div>
    </div>

    <div>
      <div class="card">
        <p class="eyebrow">The signal</p>
        <div class="hero">
          <span class="fig">{n_accel}</span>
          <span class="cap">barris where transaction volume is accelerating
          15% or more year on year</span>
        </div>
      </div>

      <div class="card" style="margin-top:16px">
        <p class="eyebrow">Accelerating</p>
        <table><thead><tr><th>Barri</th><th>Districte</th><th class="n">Prior</th>
        <th class="n">Latest</th><th class="n">Change</th></tr></thead>
        <tbody>{top_rows}</tbody></table>
      </div>

      <div class="card" style="margin-top:16px">
        <p class="eyebrow">Cooling</p>
        <table><thead><tr><th>Barri</th><th>Districte</th><th class="n">Prior</th>
        <th class="n">Latest</th><th class="n">Change</th></tr></thead>
        <tbody>{bottom_rows}</tbody></table>
      </div>

      <div class="gap" style="margin-top:16px">
        <p class="t">Price per square metre: not connected</p>
        <p>The notarial record publishes transaction counts, not prices. The price
        axis needs the Generalitat rental registry or a licensed portal feed.
        Listing level signals, days on market, price cuts and new listings, need
        the same. That is a purchase decision, and it is the first thing to settle.</p>
      </div>
    </div>
  </div>

  <details>
    <summary>Show every barri as a table</summary>
    <table style="margin-top:12px"><thead><tr><th>Barri</th><th>Districte</th>
    <th class="n">Prior 12m</th><th class="n">Latest 12m</th><th class="n">Change</th>
    <th class="n">Residential</th><th class="n">Offices</th><th>Regime</th></tr></thead>
    <tbody>{full_rows}</tbody></table>
  </details>

  <div class="foot">
    <span><b>Bartholdi</b> &nbsp;&middot;&nbsp; Barcelona real estate case</span>
    <span>Source: opendata-ajuntament.barcelona.cat, notarial property transactions
    2021 to {latest}</span>
  </div>
</div>
</body></html>
"""

if __name__ == "__main__":
    main()
