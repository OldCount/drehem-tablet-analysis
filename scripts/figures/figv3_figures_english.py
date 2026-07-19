"""
English versions of Figure 3 and Figure 6.
"""

from fig_style_v3 import *
import fig_style_v3
fig_style_v3.OUT = fig_style_v3.HERE / "figures_en"
fig_style_v3.OUT.mkdir(exist_ok=True)

# Override number formatting for English (comma for thousands, dot for decimals)
def en_ratio(v, d=2): return f"{v:.{d}f}"
def en_int(v): return f"{int(round(v)):,}"

# ===========================================================================
# Data Loading and Preparation (Shared)
# ===========================================================================
tablets = load()
clean = clean_daily(tablets)

# ===========================================================================
# Figure 3: Composition
# ===========================================================================
print("Generating Figure 3 (English)...")

yearly_3 = defaultdict(Counter)
counts_3 = Counter()
for t in clean:
    k = (t["ruler"], t["regnal_year"])
    counts_3[k] += 1
    for c, n in parse_cat(t["animals_detail"]).items():
        yearly_3[k][c] += n

keys_3 = sorted((k for k in yearly_3 if counts_3[k] >= 5 and 32 <= sort_key(*k) <= 3002),
              key=lambda k: sort_key(*k))
x_3 = np.arange(len(keys_3))
ynum_3 = [k[1] for k in keys_3]
rulers_3 = [k[0] for k in keys_3]
nvec_3 = [counts_3[k] for k in keys_3]

share_3 = {c: np.array([yearly_3[k][c] / sum(yearly_3[k].values()) * 100 for k in keys_3])
         for c in ANIMAL_ORDER}

ia_3 = keys_3.index(("Šulgi", "32"))
ib_3 = keys_3.index(("Šulgi", "42"))
BAND_LABEL_EN = "< 80 tablets per year"
XLABS_3 = [ynum_3[i] if i % 2 == 0 else "" for i in range(len(ynum_3))]

def band_with_grid_3(ax, gys, minor_gys=()):
    ax.grid(False)
    ax.axvspan(ia_3 - 0.5, ib_3 + 0.5, color="#E8E8E8", zorder=0)
    for g in gys:
        if g > 0:
            ax.axhline(g, color=GRIDC, lw=0.5, zorder=0.4)
            ax.plot([ia_3 - 0.5, ib_3 + 0.5], [g, g], color="white", lw=0.5,
                    solid_capstyle="butt", clip_on=True, zorder=0.6)
    for g in minor_gys:
        if g > 0:
            ax.axhline(g, color=GRIDC, lw=0.3, ls=(0, (4, 4)), zorder=0.4)
            ax.plot([ia_3 - 0.5, ib_3 + 0.5], [g, g], color="white", lw=0.3,
                    ls=(0, (4, 4)), solid_capstyle="butt", clip_on=True, zorder=0.6)

def tablet_panel_3(ax):
    tmax = max(nvec_3)
    ax.bar(x_3, nvec_3, color=CHARCOAL, width=0.85, zorder=2)
    ax.set_ylabel("Tablets per year")
    ax.set_ylim(0, tmax * 1.22)
    
    ax.grid(False)
    ys = [0, 250, 500, 750, 1000]
    ax.set_yticks(ys)
    ax.set_yticklabels([en_int(t) for t in ys])
    for g in ys:
        if g > 0:
            ax.axhline(g, color=GRIDC, lw=0.6, zorder=0)
    
    for xi, v in zip(x_3, nvec_3):
        ax.annotate(en_int(v), (xi, v), textcoords="offset points", xytext=(0, 2),
                    ha="center", va="bottom", rotation=90, fontsize=6,
                    color="#666666", zorder=4)
    draw_reign_separators(ax, rulers_3)
    for r, a, b in reign_segments(rulers_3):
        if (b - a + 1) < 4:
            ax.text((a + b) / 2, tmax * 0.80, r, rotation=90, ha="center",
                    va="center", color="#333333", fontsize=10, clip_on=False, zorder=5)
        else:
            ax.text((a + b) / 2, 1.02, r, transform=ax.get_xaxis_transform(),
                    ha="center", va="bottom", color="#333333", fontsize=10,
                    clip_on=False, zorder=5)

fig, (ax1, ax2) = plt.subplots(2, 1, figsize=(FIG_W, H_DOUBLE), sharex=True,
                               gridspec_kw={"height_ratios": [2, 3], "hspace": 0.09})
tablet_panel_3(ax1)

ax2.set_ylim(0, 100)
ax2.set_yticks(range(0, 101, 10))
ax2.set_yticks(range(5, 100, 10), minor=True)
band_with_grid_3(ax2, range(10, 101, 10), minor_gys=range(5, 100, 10))
ax2.text((ia_3 + ib_3) / 2, 95, BAND_LABEL_EN, ha="center", va="center",
         fontsize=7.5, fontstyle="italic", color=ANNOT, zorder=5)
draw_reign_separators(ax2, rulers_3)

for c in ANIMAL_ORDER:
    ax2.plot(x_3, share_3[c], color=ANIMAL[c], lw=1.8, ls="solid",
             alpha=0.55, solid_capstyle="round", clip_on=False, zorder=3)

for c in ANIMAL_ORDER:
    ax2.plot(x_3, share_3[c], color=ANIMAL[c], lw=0,
             marker=ANIMAL_MARK[c], markevery=1, markersize=4,
             markeredgecolor="white", markeredgewidth=0.6,
             alpha=0.75, clip_on=False,
             zorder=3.5 if c == "Bovine" else 4)

anchors = sorted(([c, ANIMAL[c], float(share_3[c][-1]), float(share_3[c][-1])]
                  for c in ANIMAL_ORDER), key=lambda a: a[2])
anchors[0][3] = max(anchors[0][3], 3.5)
for i in range(1, len(anchors)):
    if anchors[i][3] - anchors[i - 1][3] < 6:
        anchors[i][3] = anchors[i - 1][3] + 6
for name, col, y_eind, yy in anchors:
    ax2.plot([len(keys_3) - 0.85, len(keys_3) - 0.45], [y_eind, yy], color=col,
             lw=0.8, ls="solid", clip_on=False, zorder=2)
    ax2.text(len(keys_3) - 0.4, yy, name, color=col, fontsize=9.5,
             va="center", ha="left", fontweight="bold", clip_on=False)

ax2.set_ylabel("Share of identified\nanimals (%)")
ax2.set_xlim(-0.7, len(keys_3) + 3.2)
ax2.set_xticks(x_3)
ax2.set_xticklabels(XLABS_3, fontsize=8)
ax2.set_xlabel("Regnal year")
save(fig, "figuur3_samenstelling_en")


# ===========================================================================
# Figure 3 Alt: Small multiples
# ===========================================================================
print("Generating Figure 3 Alt (English)...")
fig = plt.figure(figsize=(FIG_W, 7.6))
gs = fig.add_gridspec(5, 1, height_ratios=[2, 1, 1, 1, 1], hspace=0.16)
axt = fig.add_subplot(gs[0])
minis = [fig.add_subplot(gs[i + 1], sharex=axt) for i in range(4)]

tablet_panel_3(axt)
plt.setp(axt.get_xticklabels(), visible=False)

for ax, c in zip(minis, ANIMAL_ORDER):
    ax.set_ylim(0, 80)
    ax.set_yticks([0, 40, 80])
    band_with_grid_3(ax, (40, 80))
    draw_reign_separators(ax, rulers_3)
    ax.plot(x_3, share_3[c], color=ANIMAL[c], lw=1.8, ls="solid",
            marker=ANIMAL_MARK[c], markevery=2, markersize=3.5,
            markeredgewidth=0, solid_capstyle="round", clip_on=False, zorder=3)
    yfrac = 0.12 if c == "Ovine" else 0.86
    ax.text(0.012, yfrac, c, transform=ax.transAxes, color=ANIMAL[c],
            fontsize=9.5, fontweight="bold", ha="left", va="center", zorder=5)
    if c != ANIMAL_ORDER[-1]:
        plt.setp(ax.get_xticklabels(), visible=False)

minis[-1].text((ia_3 + ib_3) / 2, 51, BAND_LABEL_EN, ha="center",
               va="center", fontsize=7.5, fontstyle="italic", color=ANNOT, zorder=5)
minis[-1].set_xlim(-0.7, len(keys_3) - 0.3)
minis[-1].set_xticks(x_3)
minis[-1].set_xticklabels(XLABS_3, fontsize=8)
minis[-1].set_xlabel("Regnal year")

fig.canvas.draw()
ytop = minis[0].get_position().y1
ybot = minis[-1].get_position().y0
fig.text(0.018, (ytop + ybot) / 2, "Share of identified animals (%)",
         rotation=90, ha="center", va="center", fontsize=11)
save(fig, "figuur3_samenstelling_alt_en")


# ===========================================================================
# Figure 6: Chronology
# ===========================================================================
print("Generating Figure 6 (English)...")
yearly_6 = defaultdict(lambda: {"tab": 0, "anim": 0})
for t in clean:
    k = (t["ruler"], t["regnal_year"])
    yearly_6[k]["tab"] += 1
    yearly_6[k]["anim"] += int(t["total_animals_certain"])
keys_6 = sorted((k for k in yearly_6
               if yearly_6[k]["tab"] >= 5 and 32 <= sort_key(*k) <= 3002),
              key=lambda k: sort_key(*k))
x_6 = np.arange(len(keys_6))
ynum_6 = [k[1] for k in keys_6]
rulers_6 = [k[0] for k in keys_6]
tabs_6 = np.array([yearly_6[k]["tab"] for k in keys_6])
means_6 = np.array([yearly_6[k]["anim"] / yearly_6[k]["tab"] for k in keys_6])

fig, (ax1, ax2) = plt.subplots(
    2, 1, figsize=(FIG_W, H_DOUBLE), sharex=True,
    gridspec_kw={"height_ratios": [2, 3], "hspace": 0.10})

# Bovenpaneel
ax1.bar(x_6, tabs_6, color=[REIGN[r] for r in rulers_6], width=0.85, zorder=2)
ax1.set_ylabel("Tablets per year")
tmax = tabs_6.max()
ax1.set_ylim(0, tmax * 1.22)

ax1.grid(False)
ys_6 = [0, 250, 500, 750, 1000]
ax1.set_yticks(ys_6)
ax1.set_yticklabels([en_int(t) for t in ys_6])
for g in ys_6:
    if g > 0:
        ax1.axhline(g, color=GRIDC, lw=0.6, zorder=0)

for xi, v in zip(x_6, tabs_6):
    ax1.annotate(en_int(v), (xi, v), textcoords="offset points",
                 xytext=(0, 2), ha="center", va="bottom", rotation=90,
                 fontsize=5.5, color="#666666", zorder=4)
draw_reign_separators(ax1, rulers_6)

for r, a, b in reign_segments(rulers_6):
    if (b - a + 1) >= 4:
        ax1.text((a + b) / 2, 1.02, r, ha="center", va="center",
                 fontsize=10, color=REIGN[r], clip_on=False, zorder=5,
                 transform=ax1.get_xaxis_transform())
    else:
        ax1.text((a + b) / 2, 0.62, r, rotation=90, ha="center",
                 va="center", fontsize=9, color=REIGN[r], clip_on=False,
                 zorder=5, transform=ax1.get_xaxis_transform())

# Onderpaneel
ia_6 = keys_6.index(("Šulgi", "32"))
ib_6 = keys_6.index(("Šulgi", "42"))
ax2.axvspan(ia_6 - 0.5, ib_6 + 0.5, color="#E8E8E8", zorder=0.4)
ax2.text((ia_6 + ib_6) / 2, 52.5, "< 80 tablets per year", ha="center",
         va="center", fontsize=7.5, fontstyle="italic", color=ANNOT,
         zorder=5)
draw_reign_separators(ax2, rulers_6)

ax2.plot(x_6, means_6, color=CHARCOAL, lw=1.8, ls="solid",
         alpha=0.55, solid_capstyle="round", clip_on=False, zorder=3)
ax2.plot(x_6, means_6, color=CHARCOAL, lw=0,
         marker="o", markersize=4,
         markeredgecolor="white", markeredgewidth=0.6,
         alpha=0.75, clip_on=False, zorder=4)
ax2.set_ylabel("Average number of\nanimals per tablet")
ax2.set_ylim(0, 55)

ax2.grid(False)
ys_6_b = list(range(0, 56, 10))
ax2.set_yticks(ys_6_b)
ax2.set_yticklabels([str(t) for t in ys_6_b])
for g in ys_6_b:
    if g > 0:
        ax2.axhline(g, color=GRIDC, lw=0.6, zorder=0)

ax2.set_yticks(range(5, 55, 10), minor=True)

for g in range(10, 56, 10):
    ax2.axhline(g, color=GRIDC, lw=0.5, zorder=0.4)
    ax2.plot([ia_6 - 0.5, ib_6 + 0.5], [g, g], color="white", lw=0.5,
             solid_capstyle="butt", clip_on=True, zorder=0.6)
for g in range(5, 56, 10):
    ax2.axhline(g, color=GRIDC, lw=0.3, ls=(0, (4, 4)), zorder=0.4)
    ax2.plot([ia_6 - 0.5, ib_6 + 0.5], [g, g], color="white", lw=0.3,
             ls=(0, (4, 4)), solid_capstyle="butt", clip_on=True, zorder=0.6)

ipk = int(np.argmax(means_6))
pklbl = (f"{REIGN_ABBR[rulers_6[ipk]]} {ynum_6[ipk]}: "
         f"{en_ratio(means_6[ipk], 1)} animals per tablet")
ax2.annotate(pklbl, xy=(x_6[ipk], means_6[ipk] + 0.7),
             xytext=(x_6[ipk] - 2.4, 47), ha="right", va="center",
             fontsize=8.5, color=ANNOT, zorder=5,
             arrowprops=dict(arrowstyle="-", lw=0.6, color=ANNOT,
                             shrinkA=2, shrinkB=2))

for ax in (ax1, ax2):
    ax.set_xlim(-0.7, len(keys_6) - 0.3)
labs_6 = [ynum_6[i] if i % 2 == 0 else "" for i in range(len(ynum_6))]
ax2.set_xticks(x_6)
ax2.set_xticklabels(labs_6, fontsize=8)
ax2.set_xlabel("Regnal year")

save(fig, "figuur6_chronologie_en")

# ===========================================================================
# Figure 1: Extraction
# ===========================================================================
print("Generating Figure 1 (English)...")
from matplotlib.patches import FancyBboxPatch, Rectangle, FancyArrowPatch

mpl.rcParams["savefig.bbox"] = "standard"

W, H = 6.9, 4.5
fig = plt.figure(figsize=(W, H))
ax = fig.add_axes([0, 0, 1, 1])
ax.set_xlim(0, W); ax.set_ylim(0, H); ax.axis("off")

L_L, L_R = 0.06, 3.32
R_L, R_R = 3.78, 6.84
HEAD_H = 0.34
TOP = H - 0.10
BODY_TOP = TOP - HEAD_H
BODY_BOT = 0.14
MS = 9.0
FS = 9.5

HL = {"blue": OI["blue"], "orange": OI["orange"],
      "green": OI["green"], "purple": OI["purple"]}
HL_LW = 1.3
HL_LS = {"blue": "solid", "orange": (0, (3.2, 1.6)),
         "green": (0, (0.9, 1.7)), "purple": (0, (4.5, 1.4, 0.8, 1.4))}
SQ_LS = {"blue": "solid", "orange": (0, (2.4, 1.2)),
         "green": (0, (0.8, 1.5)), "purple": (0, (3, 1.1, 0.8, 1.1))}
ZONE_C = "#5E7E9E"
NUM_C = "#888888"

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

panel(L_L, L_R, OI["blue"], "ATF Transliteration (P100259)")
panel(R_L, R_R, "#3F3F3F", "Extracted Database Row")

fig.canvas.draw()
_probe = ax.text(0, 0, "0" * 20, family="monospace", fontsize=MS)
_bb = _probe.get_window_extent(fig.canvas.get_renderer())
CW = (_bb.width / fig.dpi) / 20
_probe.remove()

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
    y = BODY_TOP - pad_t - i * step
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

y_top = ys[5] + 0.135
y_bot = ys[6] - 0.045
xb = x_txt + 13 * CW + 0.30
ax.plot([xb - 0.06, xb, xb, xb - 0.06], [y_top, y_top, y_bot, y_bot],
        color=OI["green"], lw=0.9, zorder=4, solid_capstyle="butt")
ax.text(xb + 0.09, (y_top + y_bot) / 2,
        "name and verb\nacross two lines",
        fontsize=7.2, style="italic", color=ANNOT,
        ha="left", va="center", zorder=4, linespacing=1.25)

y_mid = (BODY_TOP + BODY_BOT) / 2
ax.add_patch(FancyArrowPatch((L_R + 0.045, y_mid), (R_L - 0.045, y_mid),
                             arrowstyle="-|>", mutation_scale=17,
                             lw=2.4, color=OI["blue"], zorder=5))

ARROW = r"$\rightarrow$"
SILA4 = r"$\mathit{sila_4}$"
MAAND3 = r"$\mathit{u_5}$-$\mathit{bi_2}$-$\mathit{gu_7}$"
fields = [
    ("tablet id",         "P100259",                              None),
    ("animals",           f"6 × {SILA4} (lamb)",                  "blue"),
    ("total (certain)",   "6",                                    "blue"),
    ("day",               "27",                                   "purple"),
    ("month",             f"III ({MAAND3})",                      "purple"),
    ("year",              "Amar-Suen 5",                          "purple"),
    ("source",            f"Abba-saga {ARROW} office C",          "orange"),
    ("recipient",         f"Inta-ea {ARROW} office C",            "green"),
    ("transaction type",  f"{IDAB} (transfer)",                   "green"),
    ("edge total",        "6 (matches total)",                    "blue"),
    ("preservation score","1.00 (undamaged)",                     None),
]
m = len(fields)
stepR = (BODY_TOP - BODY_BOT - pad_t - pad_b) / (m - 1)
xm = R_L + 1.32
for i, (lab, val, col) in enumerate(fields):
    y = BODY_TOP - pad_t - i * stepR
    if col is not None:
        ax.add_patch(Rectangle((R_L + 0.13, y - 0.014), 0.125, 0.125,
                               fc=HL[col], alpha=0.30, ec="none", zorder=3))
        ax.add_patch(Rectangle((R_L + 0.13, y - 0.014), 0.125, 0.125,
                               fc="none", ec=HL[col], lw=HL_LW,
                               ls=SQ_LS[col], zorder=4))
    ax.text(xm, y, lab + ":", ha="right", va="baseline",
            fontsize=FS, color="#555555", zorder=4)
    ax.text(xm + 0.10, y, val, ha="left", va="baseline",
            fontsize=FS, color="#1a1a1a", zorder=4)

save(fig, "figuur1_extractie_en")
mpl.rcParams["savefig.bbox"] = "tight" # reset to default of fig_style_v3

# ===========================================================================
# Figure 2: Transaction Types
# ===========================================================================
print("Generating Figure 2 (English)...")
from matplotlib.patches import Patch

def _palatino_mathtext():
    import matplotlib.font_manager as fm
    from fontTools.ttLib import TTCollection, TTFont
    src = Path("/System/Library/Fonts/Palatino.ttc")
    if not src.exists():
        return False
    cache = HERE / "_palatino_italic.ttf"
    if not cache.exists():
        faces = [f for f in TTCollection(str(src)).fonts
                 if f["name"].getDebugName(4) == "Palatino Italic"]
        if not faces:
            return False
        faces[0].save(str(cache))
    cmap = TTFont(str(cache)).getBestCmap()
    if not {0x0161, 0x014B} <= cmap.keys():
        return False
    fm.fontManager.addfont(str(cache))
    mpl.rcParams.update({
        "mathtext.fontset": "custom",
        "mathtext.rm": "Palatino",
        "mathtext.it": "Palatino:italic",
    })
    return True
_palatino_mathtext()

RULE = {
    "transfer": "idab",
    "sub_disbursement": "summary", "running_account": "summary",
    "deficit_account": "summary",
    "expenditure": "bazi",
    "delivery": "mukux", "royal_delivery": "mukux",
    "receipt": "szubati",
    "": "over", "regular_offering": "over", "birth_record": "over",
}

totals = Counter()
for r in tablets:
    totals[RULE[r["transaction_type"]]] += int(r["total_animals_certain"] or 0)
corpus_total = sum(totals.values())

CATS = [
    ("idab",    f"Internal transfer ({IDAB})",                     INTERN),
    ("summary", f"Summary accounts ({SZA3BITA}, {NIG2KA9})",       INTERN),
    ("bazi",    f"Expenditure ({BAZI})",                           FLUX),
    ("mukux",   f"External delivery ({MUKUX})",                    FLUX),
    ("szubati", f"Physical receipt ({SZUBATI})",                   NEUTRAAL),
    ("over",    "Other / unclassified",                            NEUTRAAL),
]
CATS.sort(key=lambda c: -totals[c[0]])

fig, ax = plt.subplots(figsize=(FIG_W, 3.6))

ypos = np.arange(len(CATS))[::-1]
vals = [totals[k] for k, _, _ in CATS]
cols = [c for _, _, c in CATS]

ax.barh(ypos, vals, height=0.62, color=cols, edgecolor="white", lw=0.5, zorder=3)

for y, v in zip(ypos, vals):
    pct = round(v / corpus_total * 100)
    ax.text(v + 9000, y, f"{en_int(round(v / 1000) * 1000)} ({pct}%)",
            va="center", ha="left", fontsize=9.5, color=CHARCOAL, zorder=4)

ax.set_yticks(ypos)
ax.set_yticklabels([lab for _, lab, _ in CATS])
ax.set_xlim(0, 672000)
ax.set_ylim(-0.62, len(CATS) - 0.38)
ax.set_xticks([0, 200000, 400000, 600000])
ax.set_xticklabels([en_int(t) for t in [0, 200000, 400000, 600000]])
ax.xaxis.grid(True, color=GRIDC, lw=0.6, zorder=0)
ax.set_xlabel("Registered animals")
ax.tick_params(axis="y", length=0)

handles = [
    Patch(facecolor=FLUX,     edgecolor="none", label="delivery or expenditure"),
    Patch(facecolor=INTERN,   edgecolor="none", label="internal processing"),
    Patch(facecolor=NEUTRAAL, edgecolor="none", label="receipt confirmation\nand other"),
]
ax.legend(handles=handles, loc="lower right", bbox_to_anchor=(0.995, 0.0),
          fontsize=9, handlelength=1.1, handleheight=1.0,
          labelspacing=0.8, borderaxespad=0)

fig.tight_layout()
save(fig, "figuur2_transactietypen_en")

# ===========================================================================
# Figure 4: Seasonality
# ===========================================================================
print("Generating Figure 4 (English)...")
import matplotlib.patheffects as pe
from matplotlib.colors import TwoSlopeNorm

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
M_4 = np.array([[dm[atf].get(m, 0) / (Nval[i] / 12) for m in range(1, 13)]
              for i, (atf, _) in enumerate(rows)])

names = [f"{nl}* (n={N})" if N < LOW_N else f"{nl} (n={N})"
         for (_, nl), N in zip(rows, Nval)]

months = ["I", "II", "III", "IV", "V", "VI", "VII", "VIII", "IX", "X", "XI", "XII"]
norm = TwoSlopeNorm(vcenter=1.0, vmin=0.4, vmax=1.7)
DOT = (0, (1, 1.4))
HALO = [pe.withStroke(linewidth=2, foreground="white")]
SYM_FONT = "DejaVu Sans"

fig, ax = plt.subplots(figsize=(FIG_W, 4.45))
im = ax.imshow(M_4, cmap=RATIO_CMAP, norm=norm, aspect="auto", interpolation="nearest")

for j in range(13):
    ax.axvline(j - 0.5, color="white", lw=1.0, zorder=3)
for i in range(len(rows) + 1):
    ax.axhline(i - 0.5, color="white", lw=1.0, zorder=3)

for i in range(len(rows)):
    thr = 1 + 2 * np.sqrt(11.0 / Nval[i])
    for j in range(12):
        v = M_4[i, j]
        tc = cell_text_color(RATIO_CMAP(norm(v)))
        ax.text(j, i, en_ratio(v, 2), ha="center", va="center",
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
    if Nval[i] < LOW_N:
        lab.set_color("#666666")
ax.set_xlabel("Month (Drehem calendar)")
ax.set_xlim(-0.5, 11.5); ax.set_ylim(len(rows) - 0.5, -0.5)
ax.tick_params(length=0)

TICKS = [0.4, 0.7, 1.0, 1.3, 1.6]
cb = fig.colorbar(im, ax=ax, shrink=0.85, pad=0.02, ticks=TICKS, extend="min")
cb.set_label("Ratio to own monthly average\n(1.0 = average)")
cb.ax.set_yticklabels([en_ratio(v, 1) for v in TICKS])
cb.outline.set_linewidth(0.6)

leg = [Patch(facecolor="none", edgecolor="#222222", lw=2.6,
             label="✓  predicted, confirmed (above noise band)"),
       Patch(facecolor="none", edgecolor="#222222", lw=1.1,
             label="○  predicted, weak (within noise band)"),
       Patch(facecolor="none", edgecolor="#222222", lw=1.4, ls=DOT,
             label="✗  predicted, absent (at or below average)")]
ax.legend(handles=leg, loc="upper left", bbox_to_anchor=(-0.02, -0.155),
          ncol=1, handlelength=2.2,
          prop={"size": 8, "family": ["Palatino", "DejaVu Sans"]})

ax.text(1.01, -0.175, "* less than 150 attestations,\nratios subject to uncertainty",
        transform=ax.transAxes, fontsize=8, va="top", ha="left", color="#666666")

save(fig, "figuur4_seizoen_en")

EXTRA = [("{d}na-na-a", "Nanaya"), ("{d}be-la-at-suh-ner", "Belat-Suhner"),
         ("{d}be-la-at-dar-ra-ba-an", "Belat-Darraban"),
         ("an-nu-ni-tum", "Annunitum"),
         ("{d}nin-hur-sag", "Ninhursag"), ("{d}szara2", "Šara")]

rows_a = sorted(rows + EXTRA, key=lambda p: (-sum(dm[p[0]].values()), p[1]))
Nval_a = [sum(dm[atf].values()) for atf, _ in rows_a]
short_a = [nl for _, nl in rows_a]
M_a = np.array([[dm[atf].get(m, 0) / (Nval_a[i] / 12) for m in range(1, 13)]
                for i, (atf, _) in enumerate(rows_a)])
names_a = [f"{nl}* (n={N})" if N < LOW_N else f"{nl} (n={N})"
           for (_, nl), N in zip(rows_a, Nval_a)]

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
        ax.text(j, i, en_ratio(v, 2), ha="center", va="center",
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
ax.set_xlabel("Month (Drehem calendar)")
ax.set_xlim(-0.5, 11.5); ax.set_ylim(len(rows_a) - 0.5, -0.5)
ax.tick_params(length=0)

cb = fig.colorbar(im, ax=ax, shrink=0.85, pad=0.02, ticks=TICKS, extend="both")
cb.set_label("Ratio to own monthly average\n(1.0 = average)")
cb.ax.set_yticklabels([en_ratio(v, 1) for v in TICKS])
cb.outline.set_linewidth(0.6)

leg = [Patch(facecolor="none", edgecolor="#222222", lw=2.6,
             label="✓  predicted, confirmed (above noise band)"),
       Patch(facecolor="none", edgecolor="#222222", lw=1.1,
             label="○  predicted, weak (within noise band)"),
       Patch(facecolor="none", edgecolor="#222222", lw=1.4, ls=DOT,
             label="✗  predicted, absent (at or below average)")]
ax.legend(handles=leg, loc="upper left", bbox_to_anchor=(-0.02, -0.123),
          ncol=1, handlelength=2.2,
          prop={"size": 8, "family": ["Palatino", "DejaVu Sans"]})

ax.text(1.01, -0.139, "* less than 150 attestations,\nratios subject to uncertainty",
        transform=ax.transAxes, fontsize=8, va="top", ha="left", color="#666666")

save(fig, "figuur4_seizoen_alt_en")

# ===========================================================================
# Figure 5: Fattened (Niga) animals
# ===========================================================================
print("Generating Figure 5 (English)...")
from matplotlib.lines import Line2D

def shares(subset):
    dt, dn = Counter(), Counter()
    for t in subset:
        if not t["divine_recipients"] or not t["animals_detail"]:
            continue
        ds = [d.strip() for d in t["divine_recipients"].split("; ")]
        for entry in t["animals_detail"].split(", "):
            if "×" not in entry:
                continue
            a, _, b = entry.partition("×")
            try:
                c = int(a)
            except ValueError:
                continue
            isn = "niga" in b.lower()
            for d in ds:
                dt[d] += c
                if isn:
                    dn[d] += c
    return dt, dn

ft, fn = shares(clean)
at, an = shares(tablets)

data_5 = []
for atf, nl in DEITIES:
    if ft[atf] >= 500:
        p, lo, hi = wilson(fn[atf], ft[atf])
        full = an[atf] / at[atf] * 100 if at[atf] else 0
        data_5.append((nl, ft[atf], p, lo, hi, full))
data_5.sort(key=lambda r: -r[2])

XLABEL_5 = f"Share of fattened ({NIGA}) animals (%)"

def fig_dumbbell():
    n = len(data_5)
    ypos = list(range(n - 1, -1, -1))

    fig, ax = plt.subplots(figsize=(FIG_W, 4.0))
    ax.grid(False)
    for g in (10, 20, 30, 40):
        ax.axvline(g, color=GRIDC, lw=0.6, zorder=0)

    for (nl, nn, p, lo, hi, full), y in zip(data_5, ypos):
        ax.plot([p, full], [y, y], color="#B5B5B5", lw=1.6,
                solid_capstyle="round", zorder=2)
        ax.errorbar(p, y, xerr=[[p - lo], [hi - p]], fmt="o",
                    color=OI["blue"], markersize=7, ecolor="#777777",
                    elinewidth=1.0, capsize=2.5, capthick=1.0, zorder=4)
        ax.plot(full, y, marker="D", linestyle="none", markersize=6.5,
                color=OI["black"], markeredgecolor="white",
                markeredgewidth=0.7, zorder=5)
        ax.annotate(en_ratio(p, 1), (p, y), xytext=(0, 7),
                    textcoords="offset points", ha="center", va="bottom",
                    fontsize=7.5, color=ANNOT)
        below = abs(p - full) < 3.0
        ax.annotate(en_ratio(full, 1), (full, y),
                    xytext=(0, -8 if below else 7),
                    textcoords="offset points", ha="center",
                    va="top" if below else "bottom",
                    fontsize=7.5, color=ANNOT)

    ax.set_yticks(ypos)
    ax.set_yticklabels([f"{nl} (n={en_int(nn)})" for nl, nn, *_ in data_5])
    ax.set_ylim(-0.7, n - 0.3)
    ax.set_xlim(0, 40)
    ax.set_xticks([0, 10, 20, 30, 40])
    ax.set_xlabel(XLABEL_5)
    ax.tick_params(axis="y", length=0)

    ci_handle = ax.errorbar(np.nan, np.nan, xerr=[[1.0], [1.0]], fmt="none",
                            ecolor="#777777", elinewidth=1.0, capsize=2.5,
                            capthick=1.0,
                            label="95% confidence interval (Wilson score)")
    handles = [
        Line2D([0], [0], marker="o", linestyle="none", color=OI["blue"],
               markersize=7, label="Filtered daily corpus"),
        Line2D([0], [0], marker="D", linestyle="none", color=OI["black"],
               markeredgecolor="white", markeredgewidth=0.7, markersize=6.5,
               label="Full corpus (including account tablets)"),
        ci_handle,
    ]
    ax.legend(handles=handles, loc="upper center",
              bbox_to_anchor=(0.5, -0.17), ncol=1, handletextpad=0.6,
              labelspacing=0.35, borderaxespad=0.0)
    save(fig, "figuur5_niga_en")

def fig_grouped():
    n = len(data_5)
    x = np.arange(n)
    day = [d[2] for d in data_5]
    full = [d[5] for d in data_5]
    err = [[d[2] - d[3] for d in data_5], [d[4] - d[2] for d in data_5]]
    his = [d[4] for d in data_5]

    fig, ax = plt.subplots(figsize=(FIG_W, 4.2))
    ax.bar(x - 0.19, day, width=0.36, color=OI["blue"], zorder=2)
    ax.errorbar(x - 0.19, day, yerr=err, fmt="none", ecolor="#666666",
                elinewidth=1.0, capsize=2.5, capthick=1.0, zorder=3)
    ax.bar(x + 0.19, full, width=0.36, color=OI["orange"], zorder=2)

    for xi, (d_v, f_v, hi) in enumerate(zip(day, full, his)):
        yb, yo = hi + 0.8, f_v + 0.8
        dx = 0.07 if abs(yb - yo) < 1.6 else 0.0
        ax.text(xi - 0.19 - dx, yb, en_ratio(d_v, 1) + "%", ha="center",
                va="bottom", fontsize=7.5, color="#333333")
        ax.text(xi + 0.19 + dx, yo, en_ratio(f_v, 1) + "%", ha="center",
                va="bottom", fontsize=7.5, color="#333333")

    ax.set_ylabel(f"Share of fattened ({NIGA})\nanimals (%)")
    ax.set_ylim(0, 42)
    ref_lines(ax, [0, 10, 20, 30, 40], fmt=str)
    ax.set_xticks(x)
    ax.set_xticklabels([f"{d[0]}\n(n={en_int(d[1])})" for d in data_5],
                       fontsize=8.5)
    ax.tick_params(axis="x", length=0)

    handles = [
        Patch(facecolor=OI["blue"], label="Filtered daily corpus"),
        Patch(facecolor=OI["orange"],
              label="Full corpus (including account tablets)"),
        Line2D([0], [0], color="#666666", lw=1.0, marker="_", markersize=8,
               label="95% confidence interval (Wilson score)"),
    ]
    ax.legend(handles=handles, loc="upper right")
    save(fig, "figuur5_niga_alt_en")

fig_dumbbell()
fig_grouped()

# ===========================================================================
# Figure 7: Institutional flows
# ===========================================================================
print("Generating Figure 7 (English)...")
from matplotlib.colors import ListedColormap, BoundaryNorm
from matplotlib.path import Path as MplPath
from matplotlib.patches import PathPatch

def simp(o):
    if not o:
        return None
    for key, lab in (("Chief", "Chief"), ("Disbursal", "Disbursal"),
                     ("Shepherd", "Shepherds"), ("Dead", "Dead")):
        if key in o:
            return lab
    return None

B = BUREAU_ORDER
flow = defaultdict(int)
for t in clean:
    s, r = simp(t["source_office"]), simp(t["receiver_office"])
    if s and r and s != r:
        flow[(s, r)] += int(t["total_animals_certain"])
n = len(B)
M_7 = np.array([[flow.get((s, r), 0) for r in B] for s in B], dtype=float)

rowtot, coltot = M_7.sum(axis=1), M_7.sum(axis=0)

BUREAU_EN2 = {
    "Chief": "Central Bureau\n(Abba-saga)",
    "Disbursal": "Disbursal Office\n(Inta-ea)",
    "Shepherds": "Shepherds' Office\n(Na-lu5, etc.)",
    "Dead": "Animal Carcasses\n(Šulgi-uru-mu)"
}
BUREAU_EN = {
    "Chief": "Central Bureau",
    "Disbursal": "Disbursal Office",
    "Shepherds": "Shepherds' Office",
    "Dead": "Animal Carcasses"
}

def hoofdfiguur_7():
    fig, ax = plt.subplots(figsize=(FIG_W, 5.6))
    seq_colors = list(SEQ_COLORS)
    seq_colors[2] = "#2171B5"
    cmap = ListedColormap(seq_colors)
    cmap.set_bad("#F2F2F2")
    norm = BoundaryNorm(SEQ_BOUNDS, cmap.N)
    diag = np.eye(n, dtype=bool)
    masked = np.ma.masked_where(diag, M_7)
    ax.imshow(masked, cmap=cmap, norm=norm, aspect="equal",
              interpolation="nearest", zorder=2)

    for i in range(n):
        for j in range(n):
            if i == j:
                continue
            v = M_7[i, j]
            cls = int(np.digitize(v, [100, 1000, 10000]))
            ax.text(j, i, en_int(v), ha="center", va="center",
                    color=SEQ_TEXT[cls], fontsize=10, zorder=3)

    for k in range(n + 1):
        ax.plot([-0.5, n - 0.5], [k - 0.5, k - 0.5], color="white", lw=1.5, zorder=4)
        ax.plot([k - 0.5, k - 0.5], [-0.5, n - 0.5], color="white", lw=1.5, zorder=4)

    XT, YT = n + 0.25, n + 0.25
    for i in range(n):
        ax.text(XT, i, en_int(rowtot[i]), ha="center", va="center",
                fontsize=10, color="#333333", fontweight="bold")
    for j in range(n):
        ax.text(j, YT, en_int(coltot[j]), ha="center", va="center",
                fontsize=10, color="#333333", fontweight="bold")
    ax.text(XT, -0.82, "Σ out", ha="center", va="center",
            fontsize=9.5, color="#333333", fontweight="bold")
    ax.text(-0.68, YT, "Σ in", ha="right", va="center",
            fontsize=9.5, color="#333333", fontweight="bold")
    ax.plot([n - 0.32, n - 0.32], [-0.5, n - 0.5], color="#C8C8C8", lw=0.8)
    ax.plot([-0.5, n - 0.5], [n - 0.32, n - 0.32], color="#C8C8C8", lw=0.8)

    ax.set_xticks(range(n)); ax.set_xticklabels([BUREAU_EN2[b] for b in B])
    ax.set_yticks(range(n)); ax.set_yticklabels([BUREAU_EN2[b] for b in B])
    ax.tick_params(length=0)
    for sp in ax.spines.values():
        sp.set_visible(False)
    ax.set_xlabel("Receiving office", labelpad=10)
    ax.set_ylabel("Sending office", labelpad=10)
    ax.set_xlim(-0.5, n + 0.62)
    ax.set_ylim(n + 0.62, -1.12)

    ax.text(0.0, -0.205,
            "Diagonal: flows within the same office are excluded.",
            transform=ax.transAxes, ha="left", va="top",
            fontsize=8.5, color="#666666")

    SEQ_LABELS_EN = ["< 100", "100 - 999", "1,000 - 9,999", "≥ 10,000"]
    handles = [Patch(facecolor=seq_colors[i], edgecolor="#BBBBBB",
                     label=SEQ_LABELS_EN[i]) for i in range(4)]
    ax.legend(handles=handles, title="Number of animals", loc="upper left",
              bbox_to_anchor=(1.04, 0.92), frameon=False, alignment="left")
    save(fig, "figuur7_stromen_en")

def bezier_xy(p0, p1, p2, p3, t):
    u = 1 - t
    x = u**3 * p0[0] + 3 * u * u * t * p1[0] + 3 * u * t * t * p2[0] + t**3 * p3[0]
    y = u**3 * p0[1] + 3 * u * u * t * p1[1] + 3 * u * t * t * p2[1] + t**3 * p3[1]
    return x, y

def alt_figuur_7():
    FLOOR = 300
    GAP = 3800
    MINBLOCK = 2600
    XL0, XL1, XR0, XR1 = 0.0, 13.0, 87.0, 100.0
    left_order = B
    right_order = ["Disbursal", "Shepherds", "Dead", "Chief"]

    disp = {(s, r): max(flow[(s, r)], FLOOR) for (s, r) in flow}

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

    l_off = {s: l_top[s] + (l_h[s] - sum(disp[(s, r)] for r in right_order
                                         if (s, r) in disp)) / 2 for s in left_order}
    r_off = {r: r_top[r] + (r_h[r] - sum(disp[(s, r)] for s in left_order
                                         if (s, r) in disp)) / 2 for r in right_order}

    ribbons = []
    for s in left_order:
        for r in right_order:
            if (s, r) not in disp:
                continue
            d = disp[(s, r)]
            ribbons.append((s, r, flow[(s, r)], l_off[s], r_off[r], d))
            l_off[s] += d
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
    ax.set_ylim(total_h + 9500, -6500)
    ax.axis("off")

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

    for s in left_order:
        ax.add_patch(Rectangle((XL0, l_top[s]), XL1 - XL0, l_h[s],
                               facecolor=BUREAU[s], edgecolor="white",
                               lw=0.8, zorder=4,
                               hatch="///" if s == "Dead" else None))
    for r in right_order:
        ax.add_patch(Rectangle((XR0, r_top[r]), XR1 - XR0, r_h[r],
                               facecolor=BUREAU[r], edgecolor="white",
                               lw=0.8, zorder=4))

    for s in left_order:
        ax.text(XL0 - 2.2, l_top[s] + l_h[s] / 2,
                f"{BUREAU_EN[s]}\n{en_int(rowtot[B.index(s)])}",
                ha="right", va="center", fontsize=9, color=CHARCOAL,
                linespacing=1.15)
    for r in right_order:
        ax.text(XR1 + 2.2, r_top[r] + r_h[r] / 2,
                f"{BUREAU_EN[r]}\n{en_int(coltot[B.index(r)])}",
                ha="left", va="center", fontsize=9, color=CHARCOAL,
                linespacing=1.15)

    ax.text((XL0 + XL1) / 2 - 6, -2800, "Sending office (Σ out)",
            ha="center", va="center", fontsize=10, color=CHARCOAL,
            fontweight="bold")
    ax.text((XR0 + XR1) / 2 + 6, -2800, "Receiving office (Σ in)",
            ha="center", va="center", fontsize=10, color=CHARCOAL,
            fontweight="bold")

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
        ax.text(x, ymid, en_int(val), ha="center", va="center",
                fontsize=8.5, color="#1a1a1a", zorder=6)

    ax.text(XL0 - 2.2, total_h + 5200,
            "Block height and ribbon thickness are proportional to the number of animals; very small blocks and\n"
            "flows are drawn with a minimum height, but labels show the actual numbers.\n"
            "Flows from the animal carcasses office are hatched.\n"
            "Not labeled: animal carcasses office to disbursal office (10) and to shepherds' office (11).",
            ha="left", va="top", fontsize=8, color=ANNOT, linespacing=1.35)

    save(fig, "figuur7_stromen_alt_en")

hoofdfiguur_7()
alt_figuur_7()

print("Done.")
