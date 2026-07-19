"""
Figuur 1: Van transliteratie naar databankrij (P100259).

Tweepaneels uitlegdiagram: links de ruwe ATF-transliteratie van tablet
P100259, rechts de geëxtraheerde databankvelden, met een pijl ertussen.
Kleurcodering (Okabe-Ito, alpha 0,22) koppelt ATF-substrings aan velden;
randlijnstijl per kleurgroep dient als redundant kanaal. De splitsing van
naam en werkwoord over twee opeenvolgende regels (beide op de keerzijde,
regels 1 en 2) wordt gemarkeerd met een dunne haak en een korte annotatie.

ATF en velden geverifieerd tegen mobile/data/tablets/100.json en
drehem_extracted.csv (rij 100259).
"""
from fig_style_v3 import *
from matplotlib.patches import FancyBboxPatch, Rectangle, FancyArrowPatch

# De stijlmodule exporteert met bbox "tight" (plus 0,1 inch marge), waardoor
# de bestanden 7,1 x 4,7 inch zouden meten. Dit diagram vult de hele figuur
# zelf al; exporteer daarom op exact figuurformaat (6,9 x 4,5 inch).
mpl.rcParams["savefig.bbox"] = "standard"

# ---------------------------------------------------------------------------
# Geometrie (1 data-eenheid = 1 inch)
# ---------------------------------------------------------------------------
W, H = 6.9, 4.5
fig = plt.figure(figsize=(W, H))
ax = fig.add_axes([0, 0, 1, 1])
ax.set_xlim(0, W); ax.set_ylim(0, H); ax.axis("off")

L_L, L_R = 0.06, 3.32            # linkerpaneel
R_L, R_R = 3.78, 6.84            # rechterpaneel
HEAD_H = 0.34
TOP = H - 0.10
BODY_TOP = TOP - HEAD_H
BODY_BOT = 0.14
MS = 9.0                          # monospace-corps ATF
FS = 9.5                          # serif-corps velden

# Kleurgroepen + redundante randlijnstijl per groep. De patronen zijn grof
# genoeg om op drukformaat ook in grijswaarden (deutan/protan) uit elkaar te
# blijven: effen, streep, punt, streep-punt; lijndikte 1,3 pt.
HL = {"blue": OI["blue"], "orange": OI["orange"],
      "green": OI["green"], "purple": OI["purple"]}
HL_LW = 1.3
HL_LS = {"blue": "solid", "orange": (0, (3.2, 1.6)),
         "green": (0, (0.9, 1.7)), "purple": (0, (4.5, 1.4, 0.8, 1.4))}
SQ_LS = {"blue": "solid", "orange": (0, (2.4, 1.2)),          # zelfde patroon,
         "green": (0, (0.8, 1.5)), "purple": (0, (3, 1.1, 0.8, 1.1))}  # vierkant-schaal
ZONE_C = "#5E7E9E"               # gedempte kleur voor @obverse/@reverse/@left
NUM_C = "#888888"                # regelnummers gedempt

# ---------------------------------------------------------------------------
# Panelen en koppen
# ---------------------------------------------------------------------------
def panel(x0, x1, head_fc, head_txt):
    ax.add_patch(FancyBboxPatch(
        (x0, BODY_BOT), x1 - x0, BODY_TOP - BODY_BOT,
        boxstyle="round,pad=0.015,rounding_size=0.05",
        fc="#F8F8F5", ec="#C9C9C4", lw=0.8, zorder=1))
    ax.add_patch(Rectangle((x0, BODY_TOP), x1 - x0, HEAD_H,
                           fc=head_fc, ec="none", zorder=2))
    ax.text((x0 + x1) / 2, BODY_TOP + HEAD_H / 2, head_txt,
            ha="center", va="center", fontsize=10.5, color="white",
            fontweight="bold", zorder=3)

panel(L_L, L_R, OI["blue"], "ATF-transliteratie (P100259)")
panel(R_L, R_R, "#3F3F3F", "Geëxtraheerde databankrij")

# ---------------------------------------------------------------------------
# Monospace-letterbreedte meten (voor de onderleggers per substring)
# ---------------------------------------------------------------------------
fig.canvas.draw()
_probe = ax.text(0, 0, "0" * 20, family="monospace", fontsize=MS)
_bb = _probe.get_window_extent(fig.canvas.get_renderer())
CW = (_bb.width / fig.dpi) / 20
_probe.remove()

# ---------------------------------------------------------------------------
# Linkerpaneel: ATF-regels met zachte onderleggers
# ---------------------------------------------------------------------------
atf = [
    ("@obverse",                            None, None),
    ("1. 6(disz) sila4",                    "6(disz) sila4", "blue"),
    ("2. u4 2(u) 7(disz)-kam",              "u4 2(u) 7(disz)-kam", "purple"),
    ("3. ki ab-ba-sa6-ga-ta",               "ki ab-ba-sa6-ga-ta", "orange"),
    ("@reverse",                            None, None),
    ("1. in-ta-e3-a",                       "in-ta-e3-a", "green"),
    ("2. i3-dab5",                          "i3-dab5", "green"),
    ("3. iti u5-bi2-gu7",                   "iti u5-bi2-gu7", "purple"),
    ("4. mu en-unu6-gal {d}inanna ba-hun",  "mu en-unu6-gal {d}inanna ba-hun",
                                            "purple"),
    ("@left",                               None, None),
    ("1. 6(disz)",                          "6(disz)", "blue"),
]
n = len(atf)
pad_t, pad_b = 0.30, 0.24
step = (BODY_TOP - BODY_BOT - pad_t - pad_b) / (n - 1)
x_txt = L_L + 0.18
ys = {}
for i, (line, sub, col) in enumerate(atf):
    y = BODY_TOP - pad_t - i * step          # basislijn
    ys[i] = y
    if sub is not None:
        start = line.index(sub)
        ax.add_patch(Rectangle(
            (x_txt + start * CW - 0.025, y - 0.05),
            len(sub) * CW + 0.05, 0.185,
            fc=HL[col], alpha=0.22, ec="none", zorder=2))
        ax.add_patch(Rectangle(
            (x_txt + start * CW - 0.025, y - 0.05),
            len(sub) * CW + 0.05, 0.185,
            fc="none", ec=HL[col], lw=HL_LW, ls=HL_LS[col], zorder=3))
    if line.startswith("@"):
        ax.text(x_txt, y, line, family="monospace", fontsize=MS,
                style="italic", color=ZONE_C, va="baseline", zorder=4)
    else:
        ax.text(x_txt, y, line[:3], family="monospace", fontsize=MS,
                color=NUM_C, va="baseline", zorder=4)
        ax.text(x_txt + 3 * CW, y, line[3:], family="monospace", fontsize=MS,
                color="#1a1a1a", va="baseline", zorder=4)

# Haak: naam (keerzijde r.1) en werkwoord (r.2) over twee regels gesplitst
y_top = ys[5] + 0.135
y_bot = ys[6] - 0.045
xb = x_txt + 13 * CW + 0.30
ax.plot([xb - 0.06, xb, xb, xb - 0.06], [y_top, y_top, y_bot, y_bot],
        color=OI["green"], lw=0.9, zorder=4, solid_capstyle="butt")
ax.text(xb + 0.09, (y_top + y_bot) / 2,
        "naam en werkwoord\nover twee regels",
        fontsize=7.2, style="italic", color=ANNOT,
        ha="left", va="center", zorder=4, linespacing=1.25)

# ---------------------------------------------------------------------------
# Pijl tussen de panelen
# ---------------------------------------------------------------------------
y_mid = (BODY_TOP + BODY_BOT) / 2
ax.add_patch(FancyArrowPatch((L_R + 0.045, y_mid), (R_L - 0.045, y_mid),
                             arrowstyle="-|>", mutation_scale=17,
                             lw=2.4, color=OI["blue"], zorder=5))

# ---------------------------------------------------------------------------
# Rechterpaneel: geëxtraheerde velden
# ---------------------------------------------------------------------------
ARROW = r"$\rightarrow$"
SILA4 = r"$\mathit{sila_4}$"
MAAND3 = r"$\mathit{u_5}$-$\mathit{bi_2}$-$\mathit{gu_7}$"
fields = [
    ("tablet-id",      "P100259",                              None),
    ("dieren",         f"6 × {SILA4} (lam)",                   "blue"),
    ("totaal (zeker)", "6",                                    "blue"),
    ("dag",            "27",                                   "purple"),
    ("maand",          f"III ({MAAND3})",                      "purple"),
    ("jaar",           "Amar-Suen 5",                          "purple"),
    ("bron",           f"Abba-saga {ARROW} kantoor C",         "orange"),
    ("ontvanger",      f"Inta-ea {ARROW} kantoor C",           "green"),
    ("transactietype", f"{IDAB} (overdracht)",                 "green"),
    ("randtotaal",     "6 (gelijk aan totaal)",                "blue"),
    ("bewaringsscore", "1,00 (onbeschadigd)",                  None),
]
m = len(fields)
stepR = (BODY_TOP - BODY_BOT - pad_t - pad_b) / (m - 1)
xm = R_L + 1.32                      # scheidingskolom label | waarde
for i, (lab, val, col) in enumerate(fields):
    y = BODY_TOP - pad_t - i * stepR
    if col is not None:              # kleurvierkantje met groepsrandstijl
        ax.add_patch(Rectangle((R_L + 0.13, y - 0.014), 0.125, 0.125,
                               fc=HL[col], alpha=0.30, ec="none", zorder=3))
        ax.add_patch(Rectangle((R_L + 0.13, y - 0.014), 0.125, 0.125,
                               fc="none", ec=HL[col], lw=HL_LW,
                               ls=SQ_LS[col], zorder=4))
    ax.text(xm, y, lab + ":", ha="right", va="baseline",
            fontsize=FS, color="#555555", zorder=4)
    ax.text(xm + 0.10, y, val, ha="left", va="baseline",
            fontsize=FS, color="#1a1a1a", zorder=4)

save(fig, "figuur1_extractie")
