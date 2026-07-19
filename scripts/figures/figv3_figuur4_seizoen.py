"""
figv3_figuur4_seizoen.py, Figuur 4: maandprofiel van de attestaties per godheid.

Heatmap 8 godheden x 12 maanden. Celwaarde = attestaties in de maand gedeeld
door het eigen maandgemiddelde (jaartotaal / 12). Divergerende schaal
blauw -> wit -> echt oranje (RATIO_CMAP) rond 1,0. Door Sallaberger voorspelde
feestmaanden krijgen een kader plus hoeksymbool:
  vinkje  = boven de 2-sigma-toevalsband (bevestigd)
  cirkel  = boven gemiddeld maar binnen de toevalsband (zwak)
  kruisje = op of onder het gemiddelde (uitgebleven)
Lage-n-godheden (< 150 attestaties) krijgen een asterisk in het rijlabel.
"""
from fig_style_v3 import *

import matplotlib.patheffects as pe
from matplotlib.colors import TwoSlopeNorm
from matplotlib.patches import Patch, Rectangle

# ---------------------------------------------------------------------------
# Data-afleiding (identiek aan fig2_seizoen in thesis_figures_v2.py)
# ---------------------------------------------------------------------------
tablets = load()
clean = clean_daily(tablets)

dm = defaultdict(Counter)
for t in clean:
    if not t["divine_recipients"] or not t["month_number"]:
        continue
    try:
        m = int(t["month_number"])
    except ValueError:
        continue
    if 1 <= m <= 12:
        for d in t["divine_recipients"].split("; "):
            dm[d.strip()][m] += 1

rows = [(atf, nl) for atf, nl in DEITIES if sum(dm[atf].values()) > 0]
Nval = [sum(dm[atf].values()) for atf, _ in rows]
short = [nl for _, nl in rows]
M = np.array([[dm[atf].get(m, 0) / (Nval[i] / 12) for m in range(1, 13)]
              for i, (atf, _) in enumerate(rows)])

# Rijlabels: asterisk-conventie voor lage n (kleur grijs, niet oranje:
# oranje betekent in de cellen "boven gemiddeld").
names = [f"{nl}* (n={N})" if N < LOW_N else f"{nl} (n={N})"
         for (_, nl), N in zip(rows, Nval)]

# Verificatie van de gepubliceerde waarden
print("rijtotalen:", dict(zip(short, Nval)))
CHECKS = [("Ninurta", 2, 1.69), ("Enlil", 8, 1.47), ("Ninlil", 8, 1.57),
          ("Enlil", 12, 1.48), ("Ninlil", 12, 1.44), ("Nanna", 6, 1.43),
          ("Inanna", 10, 1.28), ("Enlil", 7, 0.72), ("Ninsun", 10, 1.60),
          ("Nanna", 9, 1.48), ("Nuska", 6, 1.70)]  # scriptie v6: robuust boven de band
for nm, mo, exp in CHECKS:
    v = M[short.index(nm), mo - 1]
    flag = "OK " if abs(v - exp) <= 0.011 else "MIS"
    print(f"  {flag} {nm} {mo:>2}: {v:.3f} (verwacht {exp:.2f})")

# ---------------------------------------------------------------------------
# Figuur
# ---------------------------------------------------------------------------
months = ["I", "II", "III", "IV", "V", "VI", "VII", "VIII", "IX", "X", "XI", "XII"]
norm = TwoSlopeNorm(vcenter=1.0, vmin=0.4, vmax=1.7)
DOT = (0, (1, 1.4))
HALO = [pe.withStroke(linewidth=2, foreground="white")]
SYM_FONT = "DejaVu Sans"

fig, ax = plt.subplots(figsize=(FIG_W, 4.45))
im = ax.imshow(M, cmap=RATIO_CMAP, norm=norm, aspect="auto", interpolation="nearest")

# Witte rasterlijnen tussen de cellen
for j in range(13):
    ax.axvline(j - 0.5, color="white", lw=1.0, zorder=3)
for i in range(len(rows) + 1):
    ax.axhline(i - 0.5, color="white", lw=1.0, zorder=3)

# Celwaarden + kaders/hoeksymbolen voor voorspelde feestmaanden
for i in range(len(rows)):
    thr = 1 + 2 * np.sqrt(11.0 / Nval[i])           # 2-sigma-toevalsband (nulmodel)
    for j in range(12):
        v = M[i, j]
        tc = cell_text_color(RATIO_CMAP(norm(v)))
        ax.text(j, i, nl_ratio(v), ha="center", va="center",
                fontsize=8, color=tc, zorder=5)
        if (short[i], j + 1) in PREDICTED:
            if v >= thr:
                sym, lw, ls = "✓", 2.6, "solid"      # bevestigd
            elif v > 1.0:
                sym, lw, ls = "○", 1.1, "solid"      # zwak
            else:
                sym, lw, ls = "✗", 1.4, DOT          # uitgebleven
            ax.add_patch(Rectangle((j - 0.5, i - 0.5), 1, 1, fill=False,
                                   edgecolor="#222222", linewidth=lw, linestyle=ls,
                                   zorder=6, clip_on=False))
            ax.text(j + 0.30, i - 0.30, sym, ha="center", va="center",
                    fontsize=8.5, color="#111111", family=SYM_FONT,
                    zorder=7, clip_on=False, path_effects=HALO)

# Assen
ax.set_xticks(range(12)); ax.set_xticklabels(months)
ax.set_yticks(range(len(rows))); ax.set_yticklabels(names)
for i, lab in enumerate(ax.get_yticklabels()):
    if Nval[i] < LOW_N:
        lab.set_color("#666666")
ax.set_xlabel("Maand (Drehem-kalender)")
ax.set_xlim(-0.5, 11.5); ax.set_ylim(len(rows) - 0.5, -0.5)
ax.tick_params(length=0)

# Kleurenbalk. extend="min": twee celwaarden liggen onder vmin=0,4
# (Ninurta V = 0,375; Nuska V = 0,391); de pijl maakt het afkappen zichtbaar,
# de gedrukte celwaarden blijven exact.
TICKS = [0.4, 0.7, 1.0, 1.3, 1.6]
cb = fig.colorbar(im, ax=ax, shrink=0.85, pad=0.02, ticks=TICKS, extend="min")
cb.set_label("Verhouding tot eigen maandgemiddelde\n(1,0 = gemiddeld)")
cb.ax.set_yticklabels([nl_ratio(v, 1) for v in TICKS])
cb.outline.set_linewidth(0.6)

# Kaderlegenda onder de figuur (drie klassen, symbool in het label)
leg = [Patch(facecolor="none", edgecolor="#222222", lw=2.6,
             label="✓  voorspeld, bevestigd (boven toevalsband)"),  # NIEUW: ruisband -> toevalsband
       Patch(facecolor="none", edgecolor="#222222", lw=1.1,
             label="○  voorspeld, zwak (binnen toevalsband)"),  # NIEUW: ruisband -> toevalsband
       Patch(facecolor="none", edgecolor="#222222", lw=1.4, ls=DOT,
             label="✗  voorspeld, uitgebleven (op of onder gemiddeld)")]
ax.legend(handles=leg, loc="upper left", bbox_to_anchor=(0.0, -0.155),
          ncol=1, handlelength=1.5,
          prop={"size": 7, "family": ["Palatino", "DejaVu Sans"]})

# Voetnoot rechtsonder (asterisk-conventie voor lage n)
ax.text(1.0, -0.155, "* minder dan 150 attestaties,\nverhoudingen onder voorbehoud",
        transform=ax.transAxes, fontsize=7.5, va="top", ha="right", color="#666666")

save(fig, "figuur4_seizoen")

# ---------------------------------------------------------------------------
# Variant: figuur4_seizoen_alt, 14 godheden = de acht hoofdrijen plus de zes
# die net onder de top vallen. Zelfde schaal en conventies. Sallaberger-
# voorspellingen (PREDICTED) bestaan alleen voor de oorspronkelijke acht;
# de zes nieuwe rijen krijgen dus geen kaders.
# ---------------------------------------------------------------------------
EXTRA = [("{d}na-na-a", "Nanaya"), ("{d}be-la-at-suh-ner", "Belat-Suhner"),
         ("{d}be-la-at-dar-ra-ba-an", "Belat-Darraban"),
         ("an-nu-ni-tum", "Annunitum"),
         ("{d}nin-hur-sag", "Ninhursag"), ("{d}szara2", "Šara")]

# Alle 14 rijen op n aflopend (gelijkspel alfabetisch: Belat-Suhner voor Nuska)
rows_a = sorted(rows + EXTRA, key=lambda p: (-sum(dm[p[0]].values()), p[1]))
Nval_a = [sum(dm[atf].values()) for atf, _ in rows_a]
short_a = [nl for _, nl in rows_a]
M_a = np.array([[dm[atf].get(m, 0) / (Nval_a[i] / 12) for m in range(1, 13)]
                for i, (atf, _) in enumerate(rows_a)])
names_a = [f"{nl}* (n={N})" if N < LOW_N else f"{nl} (n={N})"
           for (_, nl), N in zip(rows_a, Nval_a)]

# Verificatie: rijtotalen van de zes extra godheden, sortering, en gelijkheid
# van de acht hoofdrijen met de hoofdfiguur
EXTRA_N = {"Nanaya": 112, "Belat-Suhner": 92, "Belat-Darraban": 85,
           "Annunitum": 83, "Ninhursag": 77, "Šara": 74}
for nm, exp in EXTRA_N.items():
    assert Nval_a[short_a.index(nm)] == exp, (nm, Nval_a[short_a.index(nm)])
assert Nval_a == sorted(Nval_a, reverse=True)
for k, nm in enumerate(short):
    assert np.allclose(M_a[short_a.index(nm)], M[k])
print("rijtotalen alt:", dict(zip(short_a, Nval_a)))

fig, ax = plt.subplots(figsize=(FIG_W, 5.6))
im = ax.imshow(M_a, cmap=RATIO_CMAP, norm=norm, aspect="auto", interpolation="nearest")

for j in range(13):
    ax.axvline(j - 0.5, color="white", lw=1.0, zorder=3)
for i in range(len(rows_a) + 1):
    ax.axhline(i - 0.5, color="white", lw=1.0, zorder=3)

for i in range(len(rows_a)):
    thr = 1 + 2 * np.sqrt(11.0 / Nval_a[i])
    for j in range(12):
        v = M_a[i, j]
        tc = cell_text_color(RATIO_CMAP(norm(v)))
        ax.text(j, i, nl_ratio(v), ha="center", va="center",
                fontsize=8, color=tc, zorder=5)
        if (short_a[i], j + 1) in PREDICTED:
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
ax.set_yticks(range(len(rows_a))); ax.set_yticklabels(names_a)
for i, lab in enumerate(ax.get_yticklabels()):
    if Nval_a[i] < LOW_N:
        lab.set_color("#666666")
ax.set_xlabel("Maand (Drehem-kalender)")
ax.set_xlim(-0.5, 11.5); ax.set_ylim(len(rows_a) - 0.5, -0.5)
ax.tick_params(length=0)

# Kleurenbalk. extend="both": de lage-n-rijen bevatten waarden buiten
# [0,4; 1,7] (laagste 0,29 Annunitum XI; hoogste 2,27 Šara XI); de pijlen
# maken het afkappen zichtbaar, de gedrukte celwaarden blijven exact.
cb = fig.colorbar(im, ax=ax, shrink=0.85, pad=0.02, ticks=TICKS, extend="both")
cb.set_label("Verhouding tot eigen maandgemiddelde\n(1,0 = gemiddeld)")
cb.ax.set_yticklabels([nl_ratio(v, 1) for v in TICKS])
cb.outline.set_linewidth(0.6)

leg = [Patch(facecolor="none", edgecolor="#222222", lw=2.6,
             label="✓  voorspeld, bevestigd (boven toevalsband)"),  # NIEUW: ruisband -> toevalsband
       Patch(facecolor="none", edgecolor="#222222", lw=1.1,
             label="○  voorspeld, zwak (binnen toevalsband)"),  # NIEUW: ruisband -> toevalsband
       Patch(facecolor="none", edgecolor="#222222", lw=1.4, ls=DOT,
             label="✗  voorspeld, uitgebleven (op of onder gemiddeld)")]
ax.legend(handles=leg, loc="upper left", bbox_to_anchor=(0.0, -0.123),
          ncol=1, handlelength=1.5,
          prop={"size": 7, "family": ["Palatino", "DejaVu Sans"]})

ax.text(1.0, -0.123, "* minder dan 150 attestaties,\nverhoudingen onder voorbehoud",
        transform=ax.transAxes, fontsize=7.5, va="top", ha="right", color="#666666")

save(fig, "figuur4_seizoen_alt")
