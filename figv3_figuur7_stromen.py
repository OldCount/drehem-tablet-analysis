"""
figv3_figuur7_stromen.py: Figuur 7, doorstroming van dieren tussen de vier
kantoren (gefilterd corpus, ongecorrigeerde optelling).

Hoofdfiguur  : 4x4-matrix (imshow) met marginale totalen en discrete legenda.
Alternatief  : bipartiet stroomdiagram (zender links, ontvanger rechts).
"""

from fig_style_v3 import *
from matplotlib.colors import ListedColormap, BoundaryNorm
from matplotlib.patches import Patch, PathPatch, Rectangle
from matplotlib.path import Path as MplPath

# ---------------------------------------------------------------------------
# Data: identiek aan fig5_stromen() in thesis_figures_v2.py
# ---------------------------------------------------------------------------
def simp(o):
    if not o:
        return None
    for key, lab in (("Chief", "Chief"), ("Disbursal", "Disbursal"),
                     ("Shepherd", "Shepherds"), ("Dead", "Dead")):
        if key in o:
            return lab
    return None

tablets = load()
clean = clean_daily(tablets)
B = BUREAU_ORDER
flow = defaultdict(int)
for t in clean:
    s, r = simp(t["source_office"]), simp(t["receiver_office"])
    if s and r and s != r:
        flow[(s, r)] += int(t["total_animals_certain"])
n = len(B)
M = np.array([[flow.get((s, r), 0) for r in B] for s in B], dtype=float)

EXPECTED = np.array([[0, 33190, 5442, 1733],
                     [3217, 0, 3663, 9352],
                     [1032, 498, 0, 377],
                     [421, 10, 11, 0]], dtype=float)
assert np.array_equal(M, EXPECTED), f"matrix wijkt af:\n{M}"
rowtot, coltot = M.sum(axis=1), M.sum(axis=0)
assert list(rowtot) == [40365, 16232, 1907, 442], rowtot
assert list(coltot) == [4670, 33698, 9116, 11462], coltot
print("matrix geverifieerd:", {f"{s}->{r}": int(flow[(s, r)]) for (s, r) in flow})
print("rij-totalen (uit):", rowtot, " kolom-totalen (in):", coltot)

# ---------------------------------------------------------------------------
# HOOFDFIGUUR: matrix met marginale totalen
# ---------------------------------------------------------------------------
def hoofdfiguur():
    fig, ax = plt.subplots(figsize=(FIG_W, 5.6))
    # Lokale kleurstappen: klasse 2 iets donkerder dan in de stijlmodule,
    # zodat witte celtekst WCAG AA haalt (contrast >= 4,5:1 in plaats van 4,15:1).
    seq_colors = list(SEQ_COLORS)
    seq_colors[2] = "#2171B5"
    cmap = ListedColormap(seq_colors)
    cmap.set_bad("#F2F2F2")                       # diagonaal: lichtgrijs vlak
    norm = BoundaryNorm(SEQ_BOUNDS, cmap.N)
    diag = np.eye(n, dtype=bool)
    masked = np.ma.masked_where(diag, M)
    ax.imshow(masked, cmap=cmap, norm=norm, aspect="equal",
              interpolation="nearest", zorder=2)

    # celwaarden, tekstkleur per klasse (SEQ_TEXT)
    for i in range(n):
        for j in range(n):
            if i == j:
                continue
            v = M[i, j]
            cls = int(np.digitize(v, [100, 1000, 10000]))
            ax.text(j, i, nl_int(v), ha="center", va="center",
                    color=SEQ_TEXT[cls], fontsize=10, zorder=3)

    # witte scheidingslijnen binnen de matrix (alleen over de matrix zelf)
    for k in range(n + 1):
        ax.plot([-0.5, n - 0.5], [k - 0.5, k - 0.5], color="white", lw=1.5, zorder=4)
        ax.plot([k - 0.5, k - 0.5], [-0.5, n - 0.5], color="white", lw=1.5, zorder=4)

    # marginale totalen: duidelijk losstaande extra kolom en rij
    XT, YT = n + 0.25, n + 0.25                  # middelpunt totalenkolom/-rij
    for i in range(n):
        ax.text(XT, i, nl_int(rowtot[i]), ha="center", va="center",
                fontsize=10, color="#333333", fontweight="bold")
    for j in range(n):
        ax.text(j, YT, nl_int(coltot[j]), ha="center", va="center",
                fontsize=10, color="#333333", fontweight="bold")
    # kopjes van de totalen, vrij van alle andere tekst
    ax.text(XT, -0.82, "Σ uit", ha="center", va="center",
            fontsize=9.5, color="#333333", fontweight="bold")
    ax.text(-0.68, YT, "Σ in", ha="right", va="center",
            fontsize=9.5, color="#333333", fontweight="bold")
    # subtiele scheiding tussen matrix en totalen
    ax.plot([n - 0.32, n - 0.32], [-0.5, n - 0.5], color="#C8C8C8", lw=0.8)
    ax.plot([-0.5, n - 0.5], [n - 0.32, n - 0.32], color="#C8C8C8", lw=0.8)

    ax.set_xticks(range(n)); ax.set_xticklabels([BUREAU_NL2[b] for b in B])
    ax.set_yticks(range(n)); ax.set_yticklabels([BUREAU_NL2[b] for b in B])
    ax.tick_params(length=0)
    for sp in ax.spines.values():
        sp.set_visible(False)
    ax.set_xlabel("Ontvangend kantoor", labelpad=10)
    ax.set_ylabel("Verzendend kantoor", labelpad=10)
    ax.set_xlim(-0.5, n + 0.62)
    ax.set_ylim(n + 0.62, -1.12)                 # extra ruimte boven voor kopje

    # voetnoot linksonder, ruim onder de tick-labels en het as-label
    ax.text(0.0, -0.205,
            "Diagonaal: stromen binnen hetzelfde kantoor blijven buiten beschouwing.",
            transform=ax.transAxes, ha="left", va="top",
            fontsize=8.5, color="#666666")

    handles = [Patch(facecolor=seq_colors[i], edgecolor="#BBBBBB",
                     label=SEQ_LABELS[i]) for i in range(4)]
    ax.legend(handles=handles, title="Aantal dieren", loc="upper left",
              bbox_to_anchor=(1.04, 0.92), frameon=False, alignment="left")
    save(fig, "figuur7_stromen")

# ---------------------------------------------------------------------------
# ALTERNATIEF: bipartiet stroomdiagram
# ---------------------------------------------------------------------------
def bezier_xy(p0, p1, p2, p3, t):
    u = 1 - t
    x = u**3 * p0[0] + 3 * u * u * t * p1[0] + 3 * u * t * t * p2[0] + t**3 * p3[0]
    y = u**3 * p0[1] + 3 * u * u * t * p1[1] + 3 * u * t * t * p2[1] + t**3 * p3[1]
    return x, y

def alt_figuur():
    FLOOR = 300                 # minimale tekendikte van een stroom (eenheden)
    GAP = 3800                  # verticale ruimte tussen blokken
    MINBLOCK = 2600             # minimale blokhoogte
    XL0, XL1, XR0, XR1 = 0.0, 13.0, 87.0, 100.0
    left_order = B
    right_order = ["Disbursal", "Shepherds", "Dead", "Chief"]

    disp = {(s, r): max(flow[(s, r)], FLOOR) for (s, r) in flow}

    # blokhoogten (weergave) en posities, top-down
    l_h = {s: max(sum(disp[(s, r)] for r in right_order if (s, r) in disp), MINBLOCK)
           for s in left_order}
    r_h = {r: max(sum(disp[(s, r)] for s in left_order if (s, r) in disp), MINBLOCK)
           for r in right_order}
    l_top, r_top, y = {}, {}, 0.0
    for s in left_order:
        l_top[s] = y; y += l_h[s] + GAP
    y = 0.0
    for r in right_order:
        r_top[r] = y; y += r_h[r] + GAP

    # stapeling van linten binnen de blokken (gecentreerd bij lege restruimte)
    l_off = {s: l_top[s] + (l_h[s] - sum(disp[(s, r)] for r in right_order
                                         if (s, r) in disp)) / 2 for s in left_order}
    r_off = {r: r_top[r] + (r_h[r] - sum(disp[(s, r)] for s in left_order
                                         if (s, r) in disp)) / 2 for r in right_order}

    ribbons = []                 # (s, r, echte waarde, yL-top, yR-top, dikte)
    for s in left_order:
        for r in right_order:
            if (s, r) not in disp:
                continue
            d = disp[(s, r)]
            ribbons.append((s, r, flow[(s, r)], l_off[s], r_off[r], d))
            l_off[s] += d
    # rechterzijde stapelt in linkervolgorde (herbereken yR per lint)
    r_run = {r: r_top[r] + (r_h[r] - sum(disp[(s, r)] for s in left_order
                                         if (s, r) in disp)) / 2 for r in right_order}
    ribbons2 = []
    for r in right_order:
        for s in left_order:
            if (s, r) not in disp:
                continue
            d = disp[(s, r)]
            yL = next(rb[3] for rb in ribbons if rb[0] == s and rb[1] == r)
            ribbons2.append((s, r, flow[(s, r)], yL, r_run[r], d))
            r_run[r] += d
    ribbons = ribbons2

    fig, ax = plt.subplots(figsize=(FIG_W, 6.0))
    ax.set_xlim(-37, 137)
    total_h = max(max(l_top[s] + l_h[s] for s in left_order),
                  max(r_top[r] + r_h[r] for r in right_order))
    ax.set_ylim(total_h + 9500, -6500)           # y omlaag; ruimte kop + voetnoot
    ax.axis("off")

    # linten (grootste eerst, kleinste bovenop); stromen vanuit het kantoor
    # dode dieren krijgen een arcering als redundant, kleuronafhankelijk kanaal
    # (paars en groen, en paars en blauw, zijn onder kleurenblindheid verwant)
    for s, r, val, yL, yR, d in sorted(ribbons, key=lambda rb: -rb[5]):
        cx = 0.42 * (XR0 - XL1)
        top = [(XL1, yL), (XL1 + cx, yL), (XR0 - cx, yR), (XR0, yR)]
        verts = top + [(XR0, yR + d), (XR0 - cx, yR + d), (XL1 + cx, yL + d),
                       (XL1, yL + d), (XL1, yL)]
        codes = [MplPath.MOVETO] + [MplPath.CURVE4] * 3 + [MplPath.LINETO] + \
                [MplPath.CURVE4] * 3 + [MplPath.CLOSEPOLY]
        pth = MplPath(verts, codes)
        ax.add_patch(PathPatch(pth, facecolor=BUREAU[s],
                               alpha=0.55, edgecolor=BUREAU[s], lw=0.5, zorder=2))
        if s == "Dead":
            ax.add_patch(PathPatch(pth, facecolor="none", hatch="///",
                                   edgecolor="#8C4A73", lw=0, zorder=3))

    # blokken (zendend blok van het kantoor dode dieren met dezelfde arcering)
    for s in left_order:
        ax.add_patch(Rectangle((XL0, l_top[s]), XL1 - XL0, l_h[s],
                               facecolor=BUREAU[s], edgecolor="white",
                               lw=0.8, zorder=4,
                               hatch="///" if s == "Dead" else None))
    for r in right_order:
        ax.add_patch(Rectangle((XR0, r_top[r]), XR1 - XR0, r_h[r],
                               facecolor=BUREAU[r], edgecolor="white",
                               lw=0.8, zorder=4))

    # bloklabels (naam + werkelijk totaal), buiten de kolommen
    for s in left_order:
        ax.text(XL0 - 2.2, l_top[s] + l_h[s] / 2,
                f"{BUREAU_NL[s]}\n{nl_int(rowtot[B.index(s)])}",
                ha="right", va="center", fontsize=9, color=CHARCOAL,
                linespacing=1.15)
    for r in right_order:
        ax.text(XR1 + 2.2, r_top[r] + r_h[r] / 2,
                f"{BUREAU_NL[r]}\n{nl_int(coltot[B.index(r)])}",
                ha="left", va="center", fontsize=9, color=CHARCOAL,
                linespacing=1.15)

    # kolomkoppen
    ax.text((XL0 + XL1) / 2 - 6, -2800, "Verzendend kantoor (Σ uit)",
            ha="center", va="center", fontsize=10, color=CHARCOAL,
            fontweight="bold")
    ax.text((XR0 + XR1) / 2 + 6, -2800, "Ontvangend kantoor (Σ in)",
            ha="center", va="center", fontsize=10, color=CHARCOAL,
            fontweight="bold")

    # waardelabels op alle linten >= 100, op gekozen positie langs het lint;
    # de drie kleine stromen (498, 377, 421) staan op een rustig stuk van hun
    # eigen lint, alleen 10 en 11 blijven ongelabeld (zie voetnoot)
    T = {("Chief", "Disbursal"): 0.50, ("Chief", "Shepherds"): 0.50,
         ("Chief", "Dead"): 0.10, ("Disbursal", "Shepherds"): 0.84,
         ("Disbursal", "Dead"): 0.50, ("Disbursal", "Chief"): 0.50,
         ("Shepherds", "Chief"): 0.50, ("Shepherds", "Disbursal"): 0.185,
         ("Shepherds", "Dead"): 0.24, ("Dead", "Chief"): 0.50}
    for s, r, val, yL, yR, d in ribbons:
        if val < 100:
            continue
        t = T.get((s, r), 0.5)
        cx = 0.42 * (XR0 - XL1)
        x, ymid = bezier_xy((XL1, yL + d / 2), (XL1 + cx, yL + d / 2),
                            (XR0 - cx, yR + d / 2), (XR0, yR + d / 2), t)
        ax.text(x, ymid, nl_int(val), ha="center", va="center",
                fontsize=8.5, color="#1a1a1a", zorder=6)

    # voetnoot: minimale hoogten, arcering en de twee kleinste stromen
    ax.text(XL0 - 2.2, total_h + 5200,
            "Blokhoogte en lintdikte evenredig met het aantal dieren; zeer kleine blokken en\n"
            "stromen zijn met een minimale hoogte getekend, de labels tonen de werkelijke aantallen.\n"
            "Stromen vanuit het kantoor dode dieren zijn gearceerd.\n"
            "Niet gelabeld: kantoor dode dieren naar uitgiftekantoor (10) en naar herderskantoor (11).",
            ha="left", va="top", fontsize=8, color=ANNOT, linespacing=1.35)

    save(fig, "figuur7_stromen_alt")

hoofdfiguur()
alt_figuur()
