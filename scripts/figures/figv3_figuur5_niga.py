"""
figv3_figuur5_niga.py (Figuur 5): aandeel vetgemeste (niga) dieren per godheid.

HERZIENE TOESCHRIJVING. De eerdere figuur telde elk dier op een tablet mee
voor iedere godheid die op dat tablet voorkwam (dubbeltelling op meervoudige
offertabletten). Deze versie gebruikt de blok-attributie uit
drehem_extracted_NIEUW.csv, waarin elk dier aan één ontvanger toevalt, en
scheidt twee regimes:

  * offers       (deity_offerings)        : occasionele/feestoffers
  * alle dieren  (deity_animals_certain)  : offers + vaste leveringen
                                            (sa2-du11 en tempeltransfers)

Per godheid een blauwe stip = niga-aandeel binnen de offers (met
Wilson-95%-BI op het aantal offerdieren) en een zwarte ruit = niga-aandeel
over alle toegeschreven dieren. De afstand tussen beide toont hoeveel de
vaste leveringen, doorgaans weidevee (u2), het aandeel drukken.

Hoofdontwerp ("figuur5_niga"): horizontale dumbbell-plot, gesorteerd op het
offer-aandeel. Alternatief ("figuur5_niga_alt"): gegroepeerde staven.
"""
from fig_style_v3 import *
from matplotlib.lines import Line2D
from matplotlib.patches import Patch

from drehem import config
NIEUW = config.THESIS_EXTRACTED_CORRECTED


def load_nieuw():
    with open(NIEUW) as f:
        return list(csv.DictReader(f))


def clean_daily_nieuw(t, m=500):
    return [x for x in t if x["has_summary_line"] == "0" and x["has_sza3_bi_ta"] == "0"
            and x["total_animals_certain"] and 0 < int(x["total_animals_certain"]) <= m
            and x["ruler"] and x["regnal_year"]
            and int(x.get("month_span") or 1) == 1]


def parse_alloc(s):
    out = {}
    for part in (s or "").split("; "):
        if "×" in part:
            n, _, key = part.partition("×")
            try:
                out[key.strip()] = int(n)
            except ValueError:
                pass
    return out


def per_deity_niga(subset):
    """Per godheid: (offer-dieren, offer-niga, alle-dieren, alle-niga)."""
    off = Counter(); offn = Counter(); allc = Counter(); alln = Counter()
    for t in subset:
        for d, n in parse_alloc(t.get("deity_offerings")).items():
            off[d] += n
        for d, n in parse_alloc(t.get("deity_offerings_niga")).items():
            offn[d] += n
        for d, n in parse_alloc(t.get("deity_animals_certain")).items():
            allc[d] += n
        for d, n in parse_alloc(t.get("deity_animals_niga")).items():
            alln[d] += n
    return off, offn, allc, alln


tablets = load_nieuw()
clean = clean_daily_nieuw(tablets)
off, offn, allc, alln = per_deity_niga(clean)

data = []                       # (naam, n_off, p_off, lo, hi, p_all)
for atf, nl in DEITIES:
    if off[atf] == 0:
        continue
    p, lo, hi = wilson(offn[atf], off[atf])
    p_all = alln[atf] / allc[atf] * 100 if allc[atf] else 0
    data.append((nl, off[atf], p, lo, hi, p_all))
data.sort(key=lambda r: -r[2])  # aflopend naar offer-aandeel

# Verificatie-uitdraai (nieuwe waarden, ter controle tegen het rapport)
print(f"{'godheid':<9}{'offer%':>8}{'alle%':>8}{'n_off':>8}{'n_all':>8}")
for nl, n, p, lo, hi, p_all in data:
    atf = next(a for a, x in DEITIES if x == nl)
    print(f"{nl:<9}{p:>8.1f}{p_all:>8.1f}{n:>8}{allc[atf]:>8}")

XLABEL = f"Aandeel vetgemeste ({NIGA}) dieren (%)"


# ---------------------------------------------------------------------------
# Hoofdontwerp: horizontale dumbbell-plot
# ---------------------------------------------------------------------------
def fig_dumbbell():
    n = len(data)
    ypos = list(range(n - 1, -1, -1))

    fig, ax = plt.subplots(figsize=(FIG_W, 4.0))
    ax.grid(False)
    for g in (10, 20, 30, 40, 50, 60, 70):
        ax.axvline(g, color=GRIDC, lw=0.6, zorder=0)

    for (nl, nn, p, lo, hi, p_all), y in zip(data, ypos):
        ax.plot([p, p_all], [y, y], color="#B5B5B5", lw=1.6,
                solid_capstyle="round", zorder=2)
        ax.errorbar(p, y, xerr=[[p - lo], [hi - p]], fmt="o",
                    color=OI["blue"], markersize=7, ecolor="#777777",
                    elinewidth=1.0, capsize=2.5, capthick=1.0, zorder=4)
        ax.plot(p_all, y, marker="D", linestyle="none", markersize=6.5,
                color=OI["black"], markeredgecolor="white",
                markeredgewidth=0.7, zorder=5)
        ax.annotate(nl_ratio(p, 1), (p, y), xytext=(0, 7),
                    textcoords="offset points", ha="center", va="bottom",
                    fontsize=7.5, color=ANNOT)
        below = abs(p - p_all) < 4.0
        ax.annotate(nl_ratio(p_all, 1), (p_all, y),
                    xytext=(0, -8 if below else 7),
                    textcoords="offset points", ha="center",
                    va="top" if below else "bottom",
                    fontsize=7.5, color=ANNOT)

    ax.set_yticks(ypos)
    ax.set_yticklabels([f"{nl} (n={nl_int(nn)})" for nl, nn, *_ in data])
    ax.set_ylim(-0.7, n - 0.3)
    ax.set_xlim(0, 72)
    ax.set_xticks([0, 10, 20, 30, 40, 50, 60, 70])
    ax.set_xlabel(XLABEL)
    ax.tick_params(axis="y", length=0)

    ci_handle = ax.errorbar(np.nan, np.nan, xerr=[[1.0], [1.0]], fmt="none",
                            ecolor="#777777", elinewidth=1.0, capsize=2.5,
                            capthick=1.0, label="95%-interval (wilsonscore)")
    handles = [
        Line2D([0], [0], marker="o", linestyle="none", color=OI["blue"],
               markersize=7, label="Offers (occasionele / feestoffers)"),
        Line2D([0], [0], marker="D", linestyle="none", color=OI["black"],
               markeredgecolor="white", markeredgewidth=0.7, markersize=6.5,
               label="Alle toegeschreven dieren (incl. vaste leveringen)"),
        ci_handle,
    ]
    ax.legend(handles=handles, loc="upper center",
              bbox_to_anchor=(0.5, -0.17), ncol=1, handletextpad=0.6,
              labelspacing=0.35, borderaxespad=0.0)
    save(fig, "figuur5_niga")


# ---------------------------------------------------------------------------
# Alternatief: gegroepeerde staven
# ---------------------------------------------------------------------------
def fig_grouped():
    n = len(data)
    x = np.arange(n)
    day = [d[2] for d in data]
    full = [d[5] for d in data]
    err = [[d[2] - d[3] for d in data], [d[4] - d[2] for d in data]]
    his = [d[4] for d in data]

    fig, ax = plt.subplots(figsize=(FIG_W, 4.2))
    ax.bar(x - 0.19, day, width=0.36, color=OI["blue"], zorder=2)
    ax.errorbar(x - 0.19, day, yerr=err, fmt="none", ecolor="#666666",
                elinewidth=1.0, capsize=2.5, capthick=1.0, zorder=3)
    ax.bar(x + 0.19, full, width=0.36, color=OI["orange"], zorder=2)

    for xi, (d_v, f_v, hi) in enumerate(zip(day, full, his)):
        yb, yo = hi + 1.2, f_v + 1.2
        dx = 0.07 if abs(yb - yo) < 2.4 else 0.0
        ax.text(xi - 0.19 - dx, yb, nl_pct(d_v, 1), ha="center",
                va="bottom", fontsize=7.5, color="#333333")
        ax.text(xi + 0.19 + dx, yo, nl_pct(f_v, 1), ha="center",
                va="bottom", fontsize=7.5, color="#333333")

    ax.set_ylabel(f"Aandeel vetgemeste ({NIGA})\ndieren (%)")
    ax.set_ylim(0, 75)
    ref_lines(ax, [0, 20, 40, 60], fmt=str)
    ax.set_xticks(x)
    ax.set_xticklabels([f"{d[0]}\n(n={nl_int(d[1])})" for d in data],
                       fontsize=8.5)
    ax.tick_params(axis="x", length=0)

    handles = [
        Patch(facecolor=OI["blue"], label="Offers (occasionele / feestoffers)"),
        Patch(facecolor=OI["orange"],
              label="Alle toegeschreven dieren (incl. vaste leveringen)"),
        Line2D([0], [0], color="#666666", lw=1.0, marker="_", markersize=8,
               label="95%-interval (wilsonscore)"),
    ]
    ax.legend(handles=handles, loc="upper right")
    save(fig, "figuur5_niga_alt")


fig_dumbbell()
fig_grouped()
