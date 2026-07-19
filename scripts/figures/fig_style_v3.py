"""
fig_style_v3.py: gedeelde stijlmodule voor de v3-scriptiefiguren (Puzriš-Dagan).

Eén uniforme, kleurenblind-veilige stijl voor alle zeven figuren:
  * Okabe-Ito-palet, vaste kleur per entiteit, identiek over alle figuren.
  * Redundante codering verplicht: kleur is nooit het enige kanaal
    (markers, lijnstijlen, directe labels, positie).
  * Divergerende schaal blauw-wit-ORANJE (echt oranje, geen bruin) rond 1,0.
  * Nederlandse getalnotatie, volledige getallen (geen "k"-afkortingen).
  * Geen em- of en-dashes in labels; bereiken met "tot".
  * Sumerische termen cursief met subscripts via mathtext-constanten.
  * Serif (Palatino) met DejaVu-fallback voor bijzondere glyfen.

Gebruik:   from fig_style_v3 import *
Uitvoer:   save(fig, "figuur3_samenstelling")  ->  figures_v3/*.png + *.pdf
"""

import csv
from collections import Counter, defaultdict
from pathlib import Path

import matplotlib as mpl
import matplotlib.pyplot as plt
import numpy as np
from matplotlib.colors import LinearSegmentedColormap

from drehem import config

HERE = Path(__file__).resolve().parent
# Standaardinvoer: de bevroren "gepubliceerde" extractie (mei 2026) waarop de
# scriptiefiguren berusten. Enkele figuren schakelen expliciet om naar de
# ša3-bi-ta-gecorrigeerde versie (zie data/thesis/README.md).
EXTRACTED = config.THESIS_EXTRACTED_PUBLISHED
OUT = HERE / "figures_v3"
OUT.mkdir(exist_ok=True)

# ---------------------------------------------------------------------------
# 1. Masterpalet (Okabe-Ito, kleurenblind-veilig)
# ---------------------------------------------------------------------------
OI = {"blue": "#0072B2", "green": "#009E73", "orange": "#E69F00",
      "vermillion": "#D55E00", "sky": "#56B4E9", "purple": "#CC79A7",
      "yellow": "#F0E442", "grey": "#999999", "black": "#000000"}
CHARCOAL = "#444444"

# Diersoorten: kleur + marker + lijnstijl (redundante codering verplicht;
# lijnen verschillen ook zonder kleur van elkaar).
ANIMAL = {"Ovine": OI["blue"], "Caprine": OI["orange"],
          "Bovine": OI["green"], "Other": OI["grey"]}
ANIMAL_NL = {"Ovine": "Schapen", "Caprine": "Geiten",
             "Bovine": "Runderen", "Other": "Overig"}
ANIMAL_MARK = {"Ovine": "o", "Caprine": "^", "Bovine": "s", "Other": "D"}
ANIMAL_LS = {"Ovine": "solid", "Caprine": (0, (5, 2)),
             "Bovine": (0, (6, 2, 1, 2)), "Other": (0, (1, 1.6))}
ANIMAL_ORDER = ["Ovine", "Caprine", "Bovine", "Other"]

# Koningen (positie op de x-as is de primaire codering; kleur is redundant,
# de koplabels per blok maken de figuur ook in grijswaarden leesbaar).
REIGN = {"Šulgi": OI["blue"], "Amar-Suen": OI["green"],
         "Šu-Suen": OI["orange"], "Ibbi-Suen": OI["purple"]}
REIGN_ABBR = {"Šulgi": "Š", "Amar-Suen": "AS", "Šu-Suen": "ŠS", "Ibbi-Suen": "IS"}
REIGN_ORDER = ["Šulgi", "Amar-Suen", "Šu-Suen", "Ibbi-Suen"]

# Kantoren (fig. 7): vaste kleur per kantoor, naam altijd als tekstlabel erbij.
BUREAU = {"Chief": OI["blue"], "Disbursal": OI["orange"],
          "Shepherds": OI["green"], "Dead": OI["purple"]}
BUREAU_NL = {"Chief": "Hoofdambtenaar", "Disbursal": "Uitgiftekantoor",
             "Shepherds": "Herderskantoor", "Dead": "Kantoor dode dieren"}
BUREAU_NL2 = {"Chief": "Hoofd-\nambtenaar", "Disbursal": "Uitgifte-\nkantoor",
              "Shepherds": "Herders-\nkantoor", "Dead": "Kantoor\ndode dieren"}
BUREAU_ORDER = ["Chief", "Disbursal", "Shepherds", "Dead"]

# Semantisch paar (fig. 2): echte flux vs. interne verwerking/dubbeltelling.
# Blauw tegenover vermiljoen is het veiligste contrastpaar.
FLUX = OI["blue"]; INTERN = OI["vermillion"]; NEUTRAAL = OI["grey"]

# Geklasseerde sequentiële schaal (fig. 7-matrix): 4 stappen, klasse 2 donker
# genoeg voor witte tekst.
SEQ_COLORS = ["#DEEBF7", "#9ECAE1", "#3182BD", "#08519C"]
SEQ_BOUNDS = [0, 100, 1000, 10000, 1e9]
SEQ_LABELS = ["100 of minder", "101 tot 1.000", "1.001 tot 10.000", "meer dan 10.000"]
SEQ_TEXT = ["#1a1a1a", "#1a1a1a", "white", "white"]   # tekstkleur per klasse

# Divergerende schaal rond 1,0 (fig. 4): blauw -> wit -> ECHT oranje.
RATIO_CMAP = LinearSegmentedColormap.from_list(
    "blauw_wit_oranje", ["#0072B2", "#F7F7F7", "#D55E00"])

def cell_text_color(rgba):
    """Zwart of wit, gekozen op luminantie van de celkleur (WCAG-benadering)."""
    r, g, b = rgba[0], rgba[1], rgba[2]
    lum = 0.2126 * r + 0.7152 * g + 0.0722 * b
    return "#1a1a1a" if lum > 0.45 else "white"

# ---------------------------------------------------------------------------
# 2. Typografie en maten (identiek in alle figuren)
# ---------------------------------------------------------------------------
FIG_W = 6.3                      # tekstbreedte scriptie, ~16 cm
H_SINGLE = 4.2                   # standaardhoogte enkelpaneel
H_DOUBLE = 6.2                   # standaardhoogte dubbelpaneel
SERIF_STACK = ["Palatino", "STIX Two Text", "Georgia", "DejaVu Serif", "DejaVu Sans"]

mpl.rcParams.update({
    "font.family": "serif",
    "font.serif": SERIF_STACK,
    "mathtext.fontset": "dejavuserif",
    "font.size": 10.5,
    "axes.titlesize": 11.5, "axes.labelsize": 11,
    "xtick.labelsize": 9.5, "ytick.labelsize": 9.5,
    "legend.fontsize": 9.5, "legend.frameon": False,
    "axes.spines.top": False, "axes.spines.right": False,
    "axes.axisbelow": True,
    "axes.linewidth": 0.8,
    "grid.color": "#DDDDDD", "grid.linewidth": 0.5,
    "lines.linewidth": 1.8, "lines.markersize": 4.5,
    "figure.dpi": 130, "savefig.dpi": 600, "savefig.bbox": "tight",
})

GRIDC = "#E3E3E3"        # referentielijnen
SEP = "#BBBBBB"          # scheidingslijnen tussen regeringen
ANNOT = "#555555"        # annotatietekst

# ---------------------------------------------------------------------------
# 3. Nederlandse getalnotatie (volledige getallen, komma als decimaalteken)
# ---------------------------------------------------------------------------
def nl_ratio(v, d=2): return f"{v:.{d}f}".replace(".", ",")
def nl_pct(v, d=1):   return f"{v:.{d}f}".replace(".", ",") + "%"
def nl_int(v):        return f"{int(round(v)):,}".replace(",", ".")

# ---------------------------------------------------------------------------
# 4. Sumerische termen: cursief met subscripts (mathtext, geen Unicode-tofu)
# ---------------------------------------------------------------------------
MUKUX   = r"$\mathit{mu}$-$\mathit{ku_x}$"
IDAB    = r"$\mathit{i_3}$-$\mathit{dab_5}$"
BAZI    = r"$\mathit{ba}$-$\mathit{zi}$"
SZUBATI = r"$\mathit{šu}$ $\mathit{ba}$-$\mathit{ti}$"
SZA3BITA= r"$\mathit{ša_3}$-$\mathit{bi}$-$\mathit{ta}$"
NIG2KA9 = r"$\mathit{niŋ_2}$-$\mathit{ka_9}$"
NIGA    = r"$\mathit{niga}$"
SZUNIGIN= r"$\mathit{šu}$-$\mathit{niŋin_2}$"

# ---------------------------------------------------------------------------
# 5. Data-inlezen en gedeelde afleidingen (identiek aan v2-semantiek)
# ---------------------------------------------------------------------------
def load():
    with open(EXTRACTED, encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    # Normaliseer de koningsnaam: Šū-Suen (dubbele lengtemarkering) -> Šu-Suen.
    for r in rows:
        if r.get("ruler") in ("Šū-Suen", "Su-Suen"):
            r["ruler"] = "Šu-Suen"
    return rows

def clean_daily(t, m=500):
    """Gefilterd dagcorpus: geen samenvattings- of ša3-bi-ta-structuur,
    1..500 zekere dieren, gedateerd."""
    return [x for x in t if x["has_summary_line"] == "0" and x["has_sza3_bi_ta"] == "0"
            and x["total_animals_certain"] and 0 < int(x["total_animals_certain"]) <= m
            and x["ruler"] and x["regnal_year"]]

def sort_key(r, y):
    o = {"Šulgi": 0, "Amar-Suen": 1000, "Šu-Suen": 2000, "Ibbi-Suen": 3000}
    try: return o.get(r, 9000) + int(y)
    except ValueError: return 9999

def ylab(r, y): return f"{REIGN_ABBR.get(r, '?')}.{y}"

def parse_cat(detail):
    cats = Counter()
    if not detail: return cats
    groups = (("Ovine", ["udu", "u8", "sila4", "gukkal", "|u8+hul2|"]),
              ("Caprine", ["masz2", "ud5", "kir11"]),
              ("Bovine", ["gu4", "ab2", "amar"]))
    for entry in detail.split(", "):
        if "×" not in entry: continue
        a, _, b = entry.partition("×")
        try: c = int(a)
        except ValueError: continue
        base = b.strip().lower()
        for grp, pre in groups:
            if any(base.startswith(p) for p in pre):
                cats[grp] += c; break
        else:
            cats["Other"] += c
    return cats

def wilson(k, n, z=1.96):
    if n == 0: return 0.0, 0.0, 0.0
    p = k / n; d = 1 + z * z / n
    c = (p + z * z / (2 * n)) / d
    h = z * ((p * (1 - p) / n + z * z / (4 * n * n)) ** 0.5) / d
    return p * 100, (c - h) * 100, (c + h) * 100

DEITIES = [("{d}en-lil2", "Enlil"), ("{d}nin-lil2", "Ninlil"), ("{d}inanna", "Inanna"),
           ("{d}nanna", "Nanna"), ("{d}utu", "Utu"), ("{d}nin-urta", "Ninurta"),
           ("{d}nin-sun2", "Ninsun"), ("{d}nusku", "Nuska")]
PREDICTED = {("Enlil", 1), ("Enlil", 7), ("Enlil", 8), ("Enlil", 12),
             ("Ninlil", 8), ("Ninlil", 12), ("Inanna", 10),
             ("Nanna", 6), ("Nanna", 9), ("Nanna", 12), ("Ninurta", 2)}
LOW_N = 150

# ---------------------------------------------------------------------------
# 6. Gedeelde tekenfuncties
# ---------------------------------------------------------------------------
def reign_segments(rulers):
    """[(koning, start_idx, eind_idx), ...] in chronologische volgorde."""
    segs, prev, start = [], None, 0
    for i, r in enumerate(rulers):
        if r != prev:
            if prev is not None:
                segs.append((prev, start, i - 1))
            prev, start = r, i
    segs.append((prev, start, len(rulers) - 1))
    return segs

def draw_reign_separators(ax, rulers):
    for r, a, b in reign_segments(rulers):
        if a != 0:
            ax.axvline(a - 0.5, color=SEP, lw=1.0, ls="--", zorder=1)

def reign_header(ax, rulers, y, colored=True, transform_y=False):
    """Koningslabels per blok; smalle blokken (Ibbi-Suen) staand."""
    for r, a, b in reign_segments(rulers):
        rot = 0 if (b - a + 1) >= 4 else 90
        kw = dict(ha="center", va="center", fontsize=10, clip_on=False, zorder=5,
                  color=REIGN[r] if colored else "#333333")
        if transform_y:
            ax.text((a + b) / 2, y, r, rotation=rot,
                    transform=ax.get_xaxis_transform(), **kw)
        else:
            ax.text((a + b) / 2, y, r, rotation=rot, **kw)

def ref_lines(ax, ys, fmt=nl_int):
    """Schaarse horizontale referentielijnen met nette ticks."""
    ax.grid(False)
    ax.set_yticks(ys)
    ax.set_yticklabels([fmt(t) for t in ys])
    for g in ys:
        if g > 0:
            ax.axhline(g, color=GRIDC, lw=0.6, zorder=0)

def save(fig, name):
    for fmt in ("pdf", "png"):
        fig.savefig(OUT / f"{name}.{fmt}", facecolor="white", edgecolor="none")
    plt.close(fig)
    print(f"opgeslagen: {OUT / name}.png + .pdf")
