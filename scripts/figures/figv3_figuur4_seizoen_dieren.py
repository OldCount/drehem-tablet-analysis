"""
figv3_figuur4_seizoen_dieren.py, Figuur 4-variant: maandprofiel van de
TOEGESCHREVEN OFFERDIEREN per godheid (niet de attestaties).

Bron: drehem_extracted_NIEUW.csv, kolom deity_offerings (occasionele/
feestoffers; de vaste leveringen sa2-du11 en tempeltransfers staan apart in
deity_provisions en zijn hier uitgesloten, omdat ze in klompen geboekt
worden en het maandsignaal vertekenen). month_span sluit periodetabletten
uit. Celwaarde = offerdieren in de maand gedeeld door het eigen
maandgemiddelde (jaartotaal / 12).

De ruisband komt uit een permutatietoets op tabletniveau (B=2000, vaste
seed): maandlabels worden uniform hertrokken met behoud van de bijdrage per
tablet. Dat vervangt de 2-sigma-band van de attestatiefiguur, die bij
dieraantallen veel te smal zou zijn: één tablet kan tientallen dieren in
één maand leggen (overdispersie). Kaders en symbolen als in figuur 4:
  vinkje  = voorspelde feestmaand boven de permutatieband (97,5%)
  cirkel  = boven gemiddeld maar binnen de band (zwak)
  kruisje = op of onder het gemiddelde (uitgebleven)
Godheden met minder dan 150 bijdragende tabletten krijgen een asterisk.
"""
from fig_style_v3 import *

import matplotlib.patheffects as pe
from matplotlib.colors import TwoSlopeNorm
from matplotlib.patches import Patch, Rectangle

from drehem import config
NIEUW = config.THESIS_EXTRACTED_CORRECTED
B = 2000
SEED = 11

# ---------------------------------------------------------------------------
# Data-afleiding
# ---------------------------------------------------------------------------
def load_nieuw():
    with open(NIEUW) as f:
        return list(csv.DictReader(f))

def clean_daily_dieren(t, m=500):
    """Dagcorpus als in fig_style_v3.clean_daily, plus uitsluiting van
    periodetabletten (month_span > 1): hun dieren beslaan meerdere maanden."""
    return [x for x in t if x["has_summary_line"] == "0" and x["has_sza3_bi_ta"] == "0"
            and x["total_animals_certain"] and 0 < int(x["total_animals_certain"]) <= m
            and x["ruler"] and x["regnal_year"]
            and int(x.get("month_span") or 1) == 1]

def parse_alloc(field):
    out = {}
    for part in (field or "").split("; "):
        if "×" in part:
            n, _, key = part.partition("×")
            try:
                out[key.strip()] = int(n)
            except ValueError:
                pass
    return out

tablets = load_nieuw()
clean = clean_daily_dieren(tablets)

# [(maand, dieren)] per godheid; alleen tabletten met toewijzing > 0
contrib = {atf: [] for atf, _ in DEITIES}
for t in clean:
    if not t["month_number"]:
        continue
    try:
        m = int(t["month_number"])
    except ValueError:
        continue
    if not 1 <= m <= 12:
        continue
    alloc = parse_alloc(t.get("deity_offerings", ""))
    for atf, _ in DEITIES:
        n = alloc.get(atf, 0)
        if n > 0:
            contrib[atf].append((m, n))

rows = [(atf, nl) for atf, nl in DEITIES if contrib[atf]]
Nani = [sum(n for _, n in contrib[atf]) for atf, _ in rows]      # dieren
Ntab = [len(contrib[atf]) for atf, _ in rows]                    # tabletten
short = [nl for _, nl in rows]
M = np.array([[sum(n for m, n in contrib[atf] if m == mm) / (Nani[i] / 12)
               for mm in range(1, 13)]
              for i, (atf, _) in enumerate(rows)])

# Permutatieband per godheid (gepoolde 2,5/97,5-percentielen over maanden)
rng = np.random.default_rng(SEED)
def perm_band(pairs, total):
    sizes = np.array([n for _, n in pairs])
    pool = []
    for _ in range(B):
        months = rng.integers(1, 13, size=len(sizes))
        sums = np.bincount(months, weights=sizes, minlength=13)[1:13]
        pool.extend(sums / (total / 12))
    return float(np.percentile(pool, 2.5)), float(np.percentile(pool, 97.5))

bands = [perm_band(contrib[atf], Nani[i]) for i, (atf, _) in enumerate(rows)]

names = [f"{nl}* (n={nl_int(N)})" if T < LOW_N else f"{nl} (n={nl_int(N)})"
         for (_, nl), N, T in zip(rows, Nani, Ntab)]

# Verificatie: rijtotalen, celwaarden en oordeel per Sallaberger-cel
print("dagcorpus:", len(clean), "tabletten")
print("rijtotalen (dieren, zeker):", dict(zip(short, Nani)))
print("rijtotalen (tabletten):    ", dict(zip(short, Ntab)))
for i, nl in enumerate(short):
    lo, hi = bands[i]
    cells = sorted(mm for d, mm in PREDICTED if d == nl)
    for mm in cells:
        v = M[i, mm - 1]
        verdict = "bevestigd" if v >= hi else ("zwak" if v > 1.0 else "uitgebleven")
        print(f"  {nl:8s} {mm:>2}: {v:.2f}  band[{lo:.2f}; {hi:.2f}]  {verdict}")

# ---------------------------------------------------------------------------
# Figuur
# ---------------------------------------------------------------------------
months = ["I", "II", "III", "IV", "V", "VI", "VII", "VIII", "IX", "X", "XI", "XII"]
norm = TwoSlopeNorm(vcenter=1.0, vmin=0.3, vmax=2.5)
DOT = (0, (1, 1.4))
HALO = [pe.withStroke(linewidth=2, foreground="white")]
SYM_FONT = "DejaVu Sans"

fig, ax = plt.subplots(figsize=(FIG_W, 4.45))
im = ax.imshow(M, cmap=RATIO_CMAP, norm=norm, aspect="auto", interpolation="nearest")

for j in range(13):
    ax.axvline(j - 0.5, color="white", lw=1.0, zorder=3)
for i in range(len(rows) + 1):
    ax.axhline(i - 0.5, color="white", lw=1.0, zorder=3)

for i in range(len(rows)):
    _, thr = bands[i]                       # 97,5%-grens permutatieband
    for j in range(12):
        v = M[i, j]
        tc = cell_text_color(RATIO_CMAP(norm(v)))
        ax.text(j, i, nl_ratio(v), ha="center", va="center",
                fontsize=8, color=tc, zorder=5)
        if (short[i], j + 1) in PREDICTED:
            if v >= thr:
                sym, lw, ls = "✓", 2.6, "solid"
            elif v > 1.0:
                sym, lw, ls = "○", 1.1, "solid"
            else:
                sym, lw, ls = "✗", 1.4, DOT
            ax.add_patch(Rectangle((j - 0.5, i - 0.5), 1, 1, fill=False,
                                   edgecolor="#222222", linewidth=lw, linestyle=ls,
                                   zorder=6, clip_on=False))
            ax.text(j + 0.30, i - 0.30, sym, ha="center", va="center",
                    fontsize=8.5, color="#111111", family=SYM_FONT,
                    zorder=7, clip_on=False, path_effects=HALO)

ax.set_xticks(range(12)); ax.set_xticklabels(months)
ax.set_yticks(range(len(rows))); ax.set_yticklabels(names)
for i, lab in enumerate(ax.get_yticklabels()):
    if Ntab[i] < LOW_N:
        lab.set_color("#666666")
ax.set_xlabel("Maand (Drehem-kalender)")
ax.set_xlim(-0.5, 11.5); ax.set_ylim(len(rows) - 0.5, -0.5)
ax.tick_params(length=0)

# Kleurenbalk. extend="both": celwaarden lopen van 0,13 tot boven 4;
TICKS = [0.3, 0.5, 1.0, 1.5, 2.0, 2.5]
cb = fig.colorbar(im, ax=ax, shrink=0.85, pad=0.02, ticks=TICKS, extend="both")
cb.set_label("Verhouding tot eigen maandgemiddelde\n(1,0 = gemiddeld), offerdieren")
cb.ax.set_yticklabels([nl_ratio(v, 1) for v in TICKS])
cb.outline.set_linewidth(0.6)

leg = [Patch(facecolor="none", edgecolor="#222222", lw=2.6,
             label="✓  voorspeld, bevestigd (boven permutatieband)"),
       Patch(facecolor="none", edgecolor="#222222", lw=1.1,
             label="○  voorspeld, zwak (binnen band)"),
       Patch(facecolor="none", edgecolor="#222222", lw=1.4, ls=DOT,
             label="✗  voorspeld, uitgebleven (op of onder gemiddeld)")]
ax.legend(handles=leg, loc="upper left", bbox_to_anchor=(0.0, -0.155),
          ncol=1, handlelength=1.5,
          prop={"size": 7, "family": ["Palatino", "DejaVu Sans"]})

ax.text(1.05, -0.155,
        "* minder dan 150 bijdragende tabletten,\nverhoudingen onder voorbehoud",
        transform=ax.transAxes, fontsize=7.5, va="top", ha="right", color="#666666")

save(fig, "figuur4_seizoen_dieren")
