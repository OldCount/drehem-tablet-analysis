"""
Figuur 3: samenstelling van de veestapel per regeringsjaar (gefilterd dagcorpus).

Boven:  tabletten per regeringsjaar (charcoal balken, exacte telling per balk).
Onder:  aandeel per diersoort als lijnen die per jaar tot 100% sommeren, met
        redundante codering (kleur + marker + direct eindlabel met
        verbindingslijntje) zodat de figuur ook zonder kleurzicht leesbaar
        blijft. Alle lijnen zijn massief: dashes braken de volatiele lijnen
        visueel op bij elke sprong (feedback student).

Alt-variant (figuur3_samenstelling_alt): zelfde bovenpaneel, daarna vier
mini-panelen (één per soort) op een gedeelde schaal 0..80; soorten worden
door positie onderscheiden, volledig kleurenblind-bestendig.

Data-afleiding identiek aan fig1_5_samenstelling() in thesis_figures_v2.py.
"""

from fig_style_v3 import *

# ---------------------------------------------------------------------------
# Data
# ---------------------------------------------------------------------------
tablets = load()
clean = clean_daily(tablets)

yearly = defaultdict(Counter)
counts = Counter()
for t in clean:
    k = (t["ruler"], t["regnal_year"])
    counts[k] += 1
    for c, n in parse_cat(t["animals_detail"]).items():
        yearly[k][c] += n

keys = sorted((k for k in yearly if counts[k] >= 5 and 32 <= sort_key(*k) <= 3002),
              key=lambda k: sort_key(*k))
x = np.arange(len(keys))
ynum = [k[1] for k in keys]
rulers = [k[0] for k in keys]
nvec = [counts[k] for k in keys]

share = {c: np.array([yearly[k][c] / sum(yearly[k].values()) * 100 for k in keys])
         for c in ANIMAL_ORDER}

# Controles: elk jaar sommeert exact tot 100%; piekjaar AS.5 = 1.105 tabletten;
# schapenaandeel in de stabiele jaren binnen plausibele band.
for i, k in enumerate(keys):
    s = sum(share[c][i] for c in ANIMAL_ORDER)
    assert abs(s - 100.0) < 1e-9, f"som != 100% voor {k}: {s}"
assert counts[("Amar-Suen", "5")] == 1105, counts[("Amar-Suen", "5")]
i46 = keys.index(("Šulgi", "46"))
for i in range(i46, len(keys)):
    assert 40 <= share["Ovine"][i] <= 85, (keys[i], share["Ovine"][i])

# Grijze band: Š.32 (begin van de reeks) tot en met Š.42. Elk gearceerd jaar
# telt minder dan 80 tabletten (maximum 71); het eerste jaar buiten de band,
# Š.43, telt er 228. Het bandlabel "< 80 tabletten per jaar" is daarmee
# letterlijk gedekt door de tellingen in het bovenpaneel.
ia = keys.index(("Šulgi", "32"))
ib = keys.index(("Šulgi", "42"))
assert all(nvec[i] < 80 for i in range(ia, ib + 1)), nvec[ia:ib + 1]
assert keys[ib + 1] == ("Šulgi", "43") and nvec[ib + 1] == 228, (keys[ib + 1], nvec[ib + 1])
BAND_LABEL = "< 80 tabletten per jaar"

XLABS = [ynum[i] if i % 2 == 0 else "" for i in range(len(ynum))]


def band_with_grid(ax, gys, minor_gys=()):
    """Grijze low-sample-band plus horizontale gridlijnen op de gelabelde
    ticks. Binnen het x-bereik van de band worden de gridlijnen als witte
    segmenten over de bandvlek getekend (zorder boven de vlek, onder de
    datalijnen); grijs op grijs valt anders weg.
    minor_gys: tussenliggende y-waarden met smallere, gestreepte lijnen."""
    ax.grid(False)
    ax.axvspan(ia - 0.5, ib + 0.5, color="#E8E8E8", zorder=0)
    for g in gys:
        if g > 0:
            ax.axhline(g, color=GRIDC, lw=0.5, zorder=0.4)
            ax.plot([ia - 0.5, ib + 0.5], [g, g], color="white", lw=0.5,
                    solid_capstyle="butt", clip_on=True, zorder=0.6)
    for g in minor_gys:
        if g > 0:
            ax.axhline(g, color=GRIDC, lw=0.3, ls=(0, (4, 4)), zorder=0.4)
            ax.plot([ia - 0.5, ib + 0.5], [g, g], color="white", lw=0.3,
                    ls=(0, (4, 4)), solid_capstyle="butt", clip_on=True, zorder=0.6)


# ---------------------------------------------------------------------------
# Gedeeld bovenpaneel: tabletten per jaar
# ---------------------------------------------------------------------------
def tablet_panel(ax):
    tmax = max(nvec)
    ax.bar(x, nvec, color=CHARCOAL, width=0.85, zorder=2)
    ax.set_ylabel("Tabletten per jaar")
    ax.set_ylim(0, tmax * 1.22)
    ref_lines(ax, [0, 250, 500, 750, 1000])
    for xi, v in zip(x, nvec):
        ax.annotate(nl_int(v), (xi, v), textcoords="offset points", xytext=(0, 2),
                    ha="center", va="bottom", rotation=90, fontsize=6,
                    color="#666666", zorder=4)
    draw_reign_separators(ax, rulers)
    for r, a, b in reign_segments(rulers):
        if (b - a + 1) < 4:        # smal blok (Ibbi-Suen): staand, binnen het paneel
            ax.text((a + b) / 2, tmax * 0.80, r, rotation=90, ha="center",
                    va="center", color="#333333", fontsize=10, clip_on=False, zorder=5)
        else:                      # breed blok: liggend in de kopstrook boven de as
            ax.text((a + b) / 2, 1.02, r, transform=ax.get_xaxis_transform(),
                    ha="center", va="bottom", color="#333333", fontsize=10,
                    clip_on=False, zorder=5)


# ===========================================================================
# Hoofdfiguur: lijnen die tot 100% sommeren, redundant gecodeerd
# ===========================================================================
fig, (ax1, ax2) = plt.subplots(2, 1, figsize=(FIG_W, H_DOUBLE), sharex=True,
                               gridspec_kw={"height_ratios": [2, 3], "hspace": 0.09})
tablet_panel(ax1)

ax2.set_ylim(0, 100)
ax2.set_yticks(range(0, 101, 10))
ax2.set_yticks(range(5, 100, 10), minor=True)
band_with_grid(ax2, range(10, 101, 10), minor_gys=range(5, 100, 10))
ax2.text((ia + ib) / 2, 95, BAND_LABEL, ha="center", va="center",
         fontsize=7.5, fontstyle="italic", color=ANNOT, zorder=5)
draw_reign_separators(ax2, rulers)

for c in ANIMAL_ORDER:
    ax2.plot(x, share[c], color=ANIMAL[c], lw=1.8, ls="solid",
             alpha=0.55, solid_capstyle="round", clip_on=False, zorder=3)

# Markers als aparte laag: semi-transparant (als de lijnen) met witte rand.
# Runderen (Bovine) op lagere zorder zodat andere markers erboven vallen.
for c in ANIMAL_ORDER:
    ax2.plot(x, share[c], color=ANIMAL[c], lw=0,
             marker=ANIMAL_MARK[c], markevery=1, markersize=4,
             markeredgecolor="white", markeredgewidth=0.6,
             alpha=0.75, clip_on=False,
             zorder=3.5 if c == "Bovine" else 4)

# Directe eindlabels rechts, met gegarandeerd >= 6 procentpunt tussenruimte;
# het laagste label krijgt een vloer zodat het niet op de x-as valt. Een dun
# verbindingslijntje in de soortkleur koppelt elk label ondubbelzinnig aan het
# eigen lijneinde, ook waar labels verticaal zijn opgeschoven.
anchors = sorted(([ANIMAL_NL[c], ANIMAL[c], float(share[c][-1]), float(share[c][-1])]
                  for c in ANIMAL_ORDER), key=lambda a: a[2])
anchors[0][3] = max(anchors[0][3], 3.5)
for i in range(1, len(anchors)):
    if anchors[i][3] - anchors[i - 1][3] < 6:
        anchors[i][3] = anchors[i - 1][3] + 6
for name, col, y_eind, yy in anchors:
    ax2.plot([len(keys) - 0.85, len(keys) - 0.45], [y_eind, yy], color=col,
             lw=0.8, ls="solid", clip_on=False, zorder=2)
    ax2.text(len(keys) - 0.4, yy, name, color=col, fontsize=9.5,
             va="center", ha="left", fontweight="bold", clip_on=False)

ax2.set_ylabel("Aandeel van geïdentificeerde\ndieren (%)")
ax2.set_xlim(-0.7, len(keys) + 3.2)
ax2.set_xticks(x)
ax2.set_xticklabels(XLABS, fontsize=8)
ax2.set_xlabel("Regeringsjaar")
save(fig, "figuur3_samenstelling")


# ===========================================================================
# Alt-variant: kleine veelvouden (één mini-paneel per soort)
# ===========================================================================
fig = plt.figure(figsize=(FIG_W, 7.6))
gs = fig.add_gridspec(5, 1, height_ratios=[2, 1, 1, 1, 1], hspace=0.16)
axt = fig.add_subplot(gs[0])
minis = [fig.add_subplot(gs[i + 1], sharex=axt) for i in range(4)]

tablet_panel(axt)
plt.setp(axt.get_xticklabels(), visible=False)

for ax, c in zip(minis, ANIMAL_ORDER):
    ax.set_ylim(0, 80)
    ax.set_yticks([0, 40, 80])
    band_with_grid(ax, (40, 80))
    draw_reign_separators(ax, rulers)
    ax.plot(x, share[c], color=ANIMAL[c], lw=1.8, ls="solid",
            marker=ANIMAL_MARK[c], markevery=2, markersize=3.5,
            markeredgewidth=0, solid_capstyle="round", clip_on=False, zorder=3)
    # soortnaam links in het paneel; bij Schapen onderin (de lijn loopt bovenin)
    yfrac = 0.12 if c == "Ovine" else 0.86
    ax.text(0.012, yfrac, ANIMAL_NL[c], transform=ax.transAxes, color=ANIMAL[c],
            fontsize=9.5, fontweight="bold", ha="left", va="center", zorder=5)
    if c != ANIMAL_ORDER[-1]:
        plt.setp(ax.get_xticklabels(), visible=False)

# Bandlabel in het onderste mini-paneel, ruim onder het soortlabel "Overig"
# (centrum 68,8) en boven de lijnpiek in de band (34,2).
minis[-1].text((ia + ib) / 2, 51, BAND_LABEL, ha="center",
               va="center", fontsize=7.5, fontstyle="italic", color=ANNOT, zorder=5)
minis[-1].set_xlim(-0.7, len(keys) - 0.3)
minis[-1].set_xticks(x)
minis[-1].set_xticklabels(XLABS, fontsize=8)
minis[-1].set_xlabel("Regeringsjaar")

# Eén gedeeld y-aslabel voor de vier mini-panelen
fig.canvas.draw()
ytop = minis[0].get_position().y1
ybot = minis[-1].get_position().y0
fig.text(0.018, (ytop + ybot) / 2, "Aandeel van geïdentificeerde dieren (%)",
         rotation=90, ha="center", va="center", fontsize=11)
save(fig, "figuur3_samenstelling_alt")

# ---------------------------------------------------------------------------
# Rapportage van de geplotte kerncijfers
# ---------------------------------------------------------------------------
ov = share["Ovine"][i46:]; ca = share["Caprine"][i46:]
bo = share["Bovine"][i46:]; ot = share["Other"][i46:]
print(f"jaren geplot: {len(keys)} ({ylab(*keys[0])} tot {ylab(*keys[-1])})")
print(f"piekjaar AS.5: {counts[('Amar-Suen', '5')]} tabletten")
print(f"schapen vanaf S.46: {ov.min():.1f} tot {ov.max():.1f}% (gem. {ov.mean():.1f})")
print(f"geiten  vanaf S.46: {ca.min():.1f} tot {ca.max():.1f}% (gem. {ca.mean():.1f})")
print(f"runderen vanaf S.46: {bo.min():.1f} tot {bo.max():.1f}% (gem. {bo.mean():.1f})")
print(f"overig  vanaf S.46: {ot.min():.1f} tot {ot.max():.1f}% (gem. {ot.mean():.1f})")
