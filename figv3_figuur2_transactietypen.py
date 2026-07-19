"""
figv3_figuur2_transactietypen.py
Figuur 2: geregistreerde dieren naar transactietype, volledig corpus
(alle tabletten met zekere aantallen).

Classificatieregel (NIEUW: ša3-bi-ta-gecorrigeerde extractie):
  i3-dab5            = transaction_type 'transfer'                    -> 507.875 (32%)
  samenvattend       = 'sub_disbursement' + 'running_account'
                       + 'deficit_account'                            -> 271.582 (17%)
  ba-zi              = 'expenditure'                                  -> 355.046 (23%)
  mu-kux             = 'delivery' + 'royal_delivery'                  -> 184.505 (12%)
  szu ba-ti          = 'receipt'                                      -> 131.637 (8%)
  overig             = '' + 'regular_offering' + 'birth_record'       -> 113.520 (7%)
  totaal                                                              -> 1.564.165
"""
from fig_style_v3 import *
from matplotlib.patches import Patch

# ---------------------------------------------------------------------------
# Mathtext in Palatino in plaats van de DejaVu-serif-terugvaloptie uit de
# stijlmodule, zodat de cursieve Sumerische termen in hetzelfde lettertype
# staan als de omringende tekst. macOS levert Palatino als .ttc en matplotlib
# leest daarvan alleen het eerste (rechtopstaande) lettertype; het cursieve
# lettertype wordt daarom eenmalig als losse .ttf uitgepakt (cachebestand
# _palatino_italic.ttf) en apart geregistreerd. De omschakeling gebeurt
# alleen wanneer die Palatino Italic alle benodigde glyfen bevat (s-hacek
# voor "szu"/"sza3", eng voor "nig2"); anders blijft de veilige
# DejaVu-instelling uit fig_style_v3 gewoon gelden.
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
    if not {0x0161, 0x014B} <= cmap.keys():        # š en ŋ vereist
        return False
    fm.fontManager.addfont(str(cache))
    mpl.rcParams.update({
        "mathtext.fontset": "custom",
        "mathtext.rm": "Palatino",
        "mathtext.it": "Palatino:italic",
    })
    return True

_palatino_mathtext()

import fig_style_v3                                   # NIEUW: ša3-bi-ta-gecorrigeerde extractie
fig_style_v3.EXTRACTED = HERE / "drehem_extracted_NIEUW.csv"  # load() leest nu de NIEUW-csv

# ---------------------------------------------------------------------------
# Data
# ---------------------------------------------------------------------------
RULE = {
    "transfer": "idab",
    "sub_disbursement": "summary", "running_account": "summary",
    "deficit_account": "summary",
    "expenditure": "bazi",
    "delivery": "mukux", "royal_delivery": "mukux",
    "receipt": "szubati",
    "": "over", "regular_offering": "over", "birth_record": "over",
}

tablets = load()
totals = Counter()
for r in tablets:
    totals[RULE[r["transaction_type"]]] += int(r["total_animals_certain"] or 0)
corpus_total = sum(totals.values())
assert corpus_total == 1564165, corpus_total   # NIEUW: ša3-bi-ta-gecorrigeerd corpustotaal

CATS = [  # (sleutel, Nederlands label, kleurgroep)
    # Tweeregelige labels: de Sumerische term op de tweede regel houdt de
    # linkerkolom smal, zodat de balken (de eigenlijke data) breder worden.
    ("idab",    f"Interne overdracht\n({IDAB})",                   INTERN),
    ("summary", f"Samenvattende posten\n({SZA3BITA}, {NIG2KA9})",  INTERN),
    ("bazi",    f"Uitgave\n({BAZI})",                              FLUX),
    ("mukux",   f"Externe aanvoer\n({MUKUX})",                     FLUX),
    ("szubati", f"Fysieke ontvangst\n({SZUBATI})",                 NEUTRAAL),
    ("over",    "Overig /\nongeclassificeerd",                     NEUTRAAL),
]
CATS.sort(key=lambda c: -totals[c[0]])          # aflopend naar waarde

# Controle tegen de verwachte scriptiecijfers (NIEUW: zachte controle i.p.v. assert,
# omdat de ša3-bi-ta-correctie de categorietotalen verschuift)
PUBLISHED = {"idab": 32, "summary": 17, "bazi": 23,
             "mukux": 12, "szubati": 8, "over": 7}
for key, _, _ in CATS:
    v = totals[key]
    pp = PUBLISHED[key]
    got = round(v / corpus_total * 100)
    flag = "OK " if got == pp else "MIS"
    print(f"  {flag} {key:8s} {got:>2}% (verwacht {pp}%)")

# ---------------------------------------------------------------------------
# Figuur
# ---------------------------------------------------------------------------
fig, ax = plt.subplots(figsize=(FIG_W, 4.2))

ypos = np.arange(len(CATS))[::-1]               # grootste bovenaan
vals = [totals[k] for k, _, _ in CATS]
cols = [c for _, _, c in CATS]

ax.barh(ypos, vals, height=0.62, color=cols, edgecolor="white", lw=0.5, zorder=3)

# Waardelabels aan het uiteinde van de balk (afgerond op duizendtallen,
# conform de cijfers in de lopende tekst), redundant naast kleur.
for y, v in zip(ypos, vals):
    pct = round(v / corpus_total * 100)
    ax.text(v + 9000, y, f"{nl_int(round(v / 1000) * 1000)} ({pct}%)",
            va="center", ha="left", fontsize=9.5, color=CHARCOAL, zorder=4)

ax.set_yticks(ypos)
ax.set_yticklabels([lab for _, lab, _ in CATS])
ax.set_xlim(0, 672000)
ax.set_ylim(-0.62, len(CATS) - 0.38)
ax.set_xticks([0, 200000, 400000, 600000])
ax.set_xticklabels([nl_int(t) for t in [0, 200000, 400000, 600000]])
ax.xaxis.grid(True, color=GRIDC, lw=0.6, zorder=0)
ax.set_xlabel("Geregistreerde dieren")
ax.tick_params(axis="y", length=0)

handles = [
    Patch(facecolor=FLUX,     edgecolor="none", label="aanvoer of uitgave"),
    Patch(facecolor=INTERN,   edgecolor="none", label="interne verwerking"),
    Patch(facecolor=NEUTRAAL, edgecolor="none", label="ontvangstbevestiging\nen overig"),
]
ax.legend(handles=handles, loc="lower right", bbox_to_anchor=(0.995, 0.0),
          fontsize=9, handlelength=1.1, handleheight=1.0,
          labelspacing=0.8, borderaxespad=0)

fig.tight_layout()
save(fig, "figuur2_transactietypen")

# Controlewaarden naar stdout
print(f"totaal: {nl_int(corpus_total)}")
for key, lab, _ in CATS:
    v = totals[key]
    print(f"  {key:8s} {v:>9,} = {v / corpus_total * 100:5.2f}%")
