"""
Figuur 6 (figv3_figuur6_chronologie.py): temporele dekking van het gefilterde
dagcorpus (Šulgi 32 tot Ibbi-Suen 2).

Boven:  gedateerde dagtabletten per regeringsjaar, balken gekleurd per koning
        (REIGN-palet), exacte telling boven elke balk, referentielijnen op
        250/500/750/1.000, regeringslabels en stippellijnen als scheiding.
Onder:  gemiddeld aantal dieren per tablet (houtskoollijn met kleine markers),
        annotatie bij de piek (Šu-Suen 6), en dezelfde grijze band als in
        figuur 3 over de jaren met minder dan 80 tabletten (Š.32 tot Š.42);
        referentielijnen lopen wit door binnen de band. De regeringstinten en
        koplabels in het onderpaneel zijn vervallen: het bovenpaneel benoemt
        de regeringen al en de stippellijnen markeren de grenzen.

Kleur is hier redundant: positie op de x-as, scheidingslijnen en koplabels
dragen de regering ook zonder kleur. Data identiek aan fig4_5_chronologie()
in thesis_figures_v2.py (clean_daily, jaren met >= 5 tabletten, venster
Š.32 tot IS.2).

Let op: het chronologische venster is een bewuste afbakening, geen gevolg van
het tabletfilter. Vier jaren halen de drempel van vijf tabletten maar vallen
buiten het venster: Šulgi 29 (8 tabletten), Šulgi 30 (9), Šulgi 31 (8) en
Ibbi-Suen 3 (5). Dit is identiek aan de v2-pijplijn; benoem de afbakening als
keuze in de lopende tekst en in het bijschrift, zodat de lezer niet aanneemt
dat die jaren minder dan vijf tabletten hebben.
"""
from fig_style_v3 import *


def main():
    tablets = load()
    clean = clean_daily(tablets)
    yearly = defaultdict(lambda: {"tab": 0, "anim": 0})
    for t in clean:
        k = (t["ruler"], t["regnal_year"])
        yearly[k]["tab"] += 1
        yearly[k]["anim"] += int(t["total_animals_certain"])
    keys = sorted((k for k in yearly
                   if yearly[k]["tab"] >= 5 and 32 <= sort_key(*k) <= 3002),
                  key=lambda k: sort_key(*k))
    x = np.arange(len(keys))
    ynum = [k[1] for k in keys]
    rulers = [k[0] for k in keys]
    tabs = np.array([yearly[k]["tab"] for k in keys])
    means = np.array([yearly[k]["anim"] / yearly[k]["tab"] for k in keys])

    fig, (ax1, ax2) = plt.subplots(
        2, 1, figsize=(FIG_W, H_DOUBLE), sharex=True,
        gridspec_kw={"height_ratios": [2, 3], "hspace": 0.10})

    # ------------------------------------------------------------------
    # Bovenpaneel: tabletten per jaar, balkkleur per koning
    # ------------------------------------------------------------------
    ax1.bar(x, tabs, color=[REIGN[r] for r in rulers], width=0.85, zorder=2)
    ax1.set_ylabel("Tabletten per jaar")
    tmax = tabs.max()
    ax1.set_ylim(0, tmax * 1.22)
    ref_lines(ax1, [0, 250, 500, 750, 1000])
    for xi, v in zip(x, tabs):                      # exacte telling per balk
        ax1.annotate(nl_int(v), (xi, v), textcoords="offset points",
                     xytext=(0, 2), ha="center", va="bottom", rotation=90,
                     fontsize=5.5, color="#666666", zorder=4)
    draw_reign_separators(ax1, rulers)
    # Koplabels: brede regeringen liggend boven de as (als reign_header met
    # transform_y=True op y=1,02); het smalle Ibbi-Suen-blok staand in de
    # lege bovenhoek binnen het paneel, boven zijn eigen lage balken.
    for r, a, b in reign_segments(rulers):
        if (b - a + 1) >= 4:
            ax1.text((a + b) / 2, 1.02, r, ha="center", va="center",
                     fontsize=10, color=REIGN[r], clip_on=False, zorder=5,
                     transform=ax1.get_xaxis_transform())
        else:
            ax1.text((a + b) / 2, 0.62, r, rotation=90, ha="center",
                     va="center", fontsize=9, color=REIGN[r], clip_on=False,
                     zorder=5, transform=ax1.get_xaxis_transform())

    # ------------------------------------------------------------------
    # Onderpaneel: gemiddeld aantal dieren per tablet
    # ------------------------------------------------------------------
    # Grijze band over de jaren met < 80 tabletten: zelfde venster en zelfde
    # grijs (#E8E8E8) als figuur 3. Drempelcontrole op de eigen data: elk
    # jaar in de band telt < 80 tabletten, elk jaar erbuiten minstens 80.
    ia = keys.index(("Šulgi", "32"))
    ib = keys.index(("Šulgi", "42"))
    assert all(tabs[i] < 80 for i in range(ia, ib + 1)), tabs[ia:ib + 1]
    assert all(tabs[i] >= 80 for i in range(ib + 1, len(keys))), tabs[ib + 1:]
    ax2.axvspan(ia - 0.5, ib + 0.5, color="#E8E8E8", zorder=0.4)
    ax2.text((ia + ib) / 2, 52.5, "< 80 tabletten per jaar", ha="center",
             va="center", fontsize=7.5, fontstyle="italic", color=ANNOT,
             zorder=5)
    draw_reign_separators(ax2, rulers)
    # Lijn: semi-transparant, zelfde stijl als figuur 3
    ax2.plot(x, means, color=CHARCOAL, lw=1.8, ls="solid",
             alpha=0.55, solid_capstyle="round", clip_on=False, zorder=3)
    # Markers: aparte laag met witte rand, iets minder transparant
    ax2.plot(x, means, color=CHARCOAL, lw=0,
             marker="o", markersize=4,
             markeredgecolor="white", markeredgewidth=0.6,
             alpha=0.75, clip_on=False, zorder=4)
    ax2.set_ylabel("Gemiddeld aantal\ndieren per tablet")
    ax2.set_ylim(0, 55)
    ref_lines(ax2, list(range(0, 56, 10)), fmt=str)
    ax2.set_yticks(range(5, 55, 10), minor=True)
    # Horizontale gidslijnen: major elke 10, minor (gestreept) elke 5
    ax2.grid(False)
    for g in range(10, 56, 10):
        ax2.axhline(g, color=GRIDC, lw=0.5, zorder=0.4)
        ax2.plot([ia - 0.5, ib + 0.5], [g, g], color="white", lw=0.5,
                 solid_capstyle="butt", clip_on=True, zorder=0.6)
    for g in range(5, 56, 10):
        ax2.axhline(g, color=GRIDC, lw=0.3, ls=(0, (4, 4)), zorder=0.4)
        ax2.plot([ia - 0.5, ib + 0.5], [g, g], color="white", lw=0.3,
                 ls=(0, (4, 4)), solid_capstyle="butt", clip_on=True, zorder=0.6)

    # Annotatie bij de piek (hoogste gemiddelde in het venster: Šu-Suen 6)
    ipk = int(np.argmax(means))
    pklbl = (f"{REIGN_ABBR[rulers[ipk]]} {ynum[ipk]}: "
             f"{nl_ratio(means[ipk], 1)} dieren per tablet")
    ax2.annotate(pklbl, xy=(x[ipk], means[ipk] + 0.7),
                 xytext=(x[ipk] - 2.4, 47), ha="right", va="center",
                 fontsize=8.5, color=ANNOT, zorder=5,
                 arrowprops=dict(arrowstyle="-", lw=0.6, color=ANNOT,
                                 shrinkA=2, shrinkB=2))

    # ------------------------------------------------------------------
    # Gedeelde x-as: elk tweede regeringsjaar gelabeld
    # ------------------------------------------------------------------
    for ax in (ax1, ax2):
        ax.set_xlim(-0.7, len(keys) - 0.3)
    labs = [ynum[i] if i % 2 == 0 else "" for i in range(len(ynum))]
    ax2.set_xticks(x)
    ax2.set_xticklabels(labs, fontsize=8)
    ax2.set_xlabel("Regeringsjaar")

    save(fig, "figuur6_chronologie")

    # Verificatie van de kerngetallen
    assert yearly[("Amar-Suen", "5")]["tab"] == 1105
    assert keys[ipk] == ("Šu-Suen", "6") and abs(means[ipk] - 42.3) < 0.05
    imax = int(np.argmax(tabs))
    print(f"venster: {ylab(*keys[0])} tot {ylab(*keys[-1])}, {len(keys)} jaren")
    print(f"maximum bovenpaneel: {ylab(*keys[imax])} = {tabs[imax]} tabletten")
    print(f"maximum onderpaneel: {ylab(*keys[ipk])} = {means[ipk]:.2f} dieren per tablet")


if __name__ == "__main__":
    main()
