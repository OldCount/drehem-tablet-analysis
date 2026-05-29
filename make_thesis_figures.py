"""
make_thesis_figures.py

Generate the five thesis figures for the Puzriš-Dagan animal-count chapter.

Each figure is built around one task-abstraction pair (Munzner 2014, ch.3) and
designed to be print-safe, colourblind-friendly (Okabe-Ito palette where
qualitative colour is needed; viridis for sequential), and reproducible from
drehem_extracted.csv.

Outputs (PNG + SVG) land in cdli_data/thesis_figures/.

Run from the cdli_data directory:
    python3 make_thesis_figures.py
"""

from __future__ import annotations

import csv
import os
import re
from collections import Counter, defaultdict
from pathlib import Path

import matplotlib as mpl
import matplotlib.pyplot as plt
import numpy as np

# ---------------------------------------------------------------------------
# Paths and global plot defaults
# ---------------------------------------------------------------------------

HERE = Path(__file__).resolve().parent
EXTRACTED = HERE / "drehem_extracted.csv"
OUT_DIR = HERE / "thesis_figures"
OUT_DIR.mkdir(exist_ok=True)

# Use a print-friendly serif body font but keep the math/ticks sans for
# readability. Stays within matplotlib's bundled DejaVu fonts so the figures
# render without external font dependencies.
mpl.rcParams.update({
    "font.family": "DejaVu Sans",
    "font.size": 9,
    "axes.titlesize": 11,
    "axes.titleweight": "bold",
    "axes.labelsize": 9,
    "axes.spines.top": False,
    "axes.spines.right": False,
    "axes.grid": False,
    "xtick.direction": "out",
    "ytick.direction": "out",
    "legend.frameon": False,
    "legend.fontsize": 8,
    "figure.dpi": 120,
    "savefig.dpi": 200,
    "savefig.bbox": "tight",
})

# ---------------------------------------------------------------------------
# Reign sequence and period labels
# ---------------------------------------------------------------------------

# (canonical name, abbreviation, length in years). Length matches the
# visualizer (tablet_visualizer.py). The corpus only covers Š.26 → IS.02 in
# practice, but we keep the full reign lengths so the X axis is correct.
RULER_ORDER = [
    ("Šulgi",     "Š",  48),
    ("Amar-Suen", "AS",  9),
    ("Šū-Suen",   "ŠS",  9),
    ("Ibbi-Suen", "IS", 24),
]

RULER_BY_NAME = {n: (a, ln) for n, a, ln in RULER_ORDER}
RULER_RANK = {n: i for i, (n, _, _) in enumerate(RULER_ORDER)}
ABBR_TO_NAME = {a: n for n, a, _ in RULER_ORDER}
ALIAS = {
    "Shulgi": "Šulgi",
    "Su-Suen": "Šū-Suen",
    "mar-Suen": "Amar-Suen",
}

# Dutch reign labels for figure captions.
RULER_DUTCH = {
    "Šulgi":     "Šulgi",
    "Amar-Suen": "Amar-Suena",
    "Šū-Suen":   "Šu-Suena",
    "Ibbi-Suen": "Ibbi-Suena",
}


def normalize_ruler(name: str) -> str | None:
    if name in RULER_BY_NAME:
        return name
    if name in ALIAS:
        return ALIAS[name]
    return None


def period_label(ruler: str, year: int) -> str:
    a, _ = RULER_BY_NAME[ruler]
    return f"{a}.{year:02d}"


def absolute_year(ruler: str, year: int) -> int:
    """Position on a single linear axis spanning all four reigns."""
    offset = 0
    for n, _, ln in RULER_ORDER:
        if n == ruler:
            return offset + year
        offset += ln
    return -1


# ---------------------------------------------------------------------------
# Animal categorisation (matches the dashboard's 8-category scheme)
# ---------------------------------------------------------------------------

ANIMAL_CATEGORIES = {
    "sheep_adult":  {"members": {"udu", "u8"}},
    "sheep_young":  {"members": {"sila4", "kir11"}},
    "goat_adult":   {"members": {"masz2", "ud5"}},
    "goat_young":   {"members": {"masz", "masz-da3"}},
    "cattle_adult": {"members": {"gu4", "ab2"}},
    "cattle_young": {"members": {"amar"}},
    "equids":       {"members": {"ansze", "anše", "{ansze}kunga2"}},
    "other":        {"members": set()},
}

# Display order for the eight-category figures (sheep first, ovicaprids
# grouped, cattle, then equids and remainder).
CAT_ORDER_8 = [
    "sheep_adult", "sheep_young",
    "goat_adult",  "goat_young",
    "cattle_adult", "cattle_young",
    "equids", "other",
]

# Dutch labels, since the thesis is in Dutch.
CAT_LABEL_NL = {
    "sheep_adult":  "Schapen (volwassen)",
    "sheep_young":  "Lammeren",
    "goat_adult":   "Geiten (volwassen)",
    "goat_young":   "Geitjes",
    "cattle_adult": "Runderen (volwassen)",
    "cattle_young": "Kalveren",
    "equids":       "Equiden",
    "other":        "Overige",
}

# Super-category grouping for Figure 2 (4-way main + 8-way appendix).
SUPER_OF = {
    "sheep_adult":  "ovicapriden",
    "sheep_young":  "ovicapriden",
    "goat_adult":   "ovicapriden",
    "goat_young":   "ovicapriden",
    "cattle_adult": "runderen",
    "cattle_young": "runderen",
    "equids":       "equiden",
    "other":        "overige",
}
SUPER_ORDER = ["ovicapriden", "runderen", "equiden", "overige"]
SUPER_LABEL_NL = {
    "ovicapriden": "Ovicapriden (schapen + geiten)",
    "runderen":    "Runderen",
    "equiden":     "Equiden",
    "overige":     "Overige",
}

# Okabe-Ito palette (colourblind-safe, print-safe). We map super-categories
# to four well-spaced hues and use a luminance-paired pastel for the "young"
# variant within each animal-pair (sheep, goat, cattle).
PALETTE = {
    # 4-way (super-categories)
    "ovicapriden": "#009E73",  # bluish green
    "runderen":    "#CC79A7",  # reddish purple
    "equiden":     "#E69F00",  # orange
    "overige":     "#999999",  # neutral grey

    # 8-way (kept hue-consistent with super; light variant for "young")
    "sheep_adult":  "#009E73",
    "sheep_young":  "#7FCEB6",
    "goat_adult":   "#0072B2",
    "goat_young":   "#86B6D8",
    "cattle_adult": "#CC79A7",
    "cattle_young": "#E5BCD2",
    "equids":       "#E69F00",
    "other":        "#999999",
}


# ---------------------------------------------------------------------------
# Flow filter (mirrors the dashboard)
# ---------------------------------------------------------------------------

TX_FLOW = {
    "delivery":         "in",
    "royal_delivery":   "in",
    "birth_record":     "in",
    "expenditure":      "out",
    "regular_offering": "out",
    "transfer":         "internal",
    "receipt":          "internal",
    "running_account":  "internal",
    "deficit_account":  "internal",
    "sub_disbursement": "internal",
}


def flow_of(tx: str) -> str:
    return TX_FLOW.get((tx or "").lower(), "other")


# ---------------------------------------------------------------------------
# animals_detail parser
# ---------------------------------------------------------------------------

# Matches "N×animal-qualifier" or "[imp:N]×animal-qualifier" entries.
ANIMAL_RE = re.compile(r"(?:\[imp:(\d+)\]|(\d+))\s*[×x]\s*([^,]+)")


def parse_animals(detail: str):
    for m in ANIMAL_RE.finditer(detail or ""):
        n = int(m.group(1) or m.group(2))
        animal = m.group(3).strip()
        if animal:
            yield n, animal


def animal_base(term: str) -> str:
    if not term:
        return ""
    if term.startswith("{") and "}" in term:
        return term
    return re.split(r"[-\s]", term, 1)[0]


def animal_category(term: str) -> str:
    base = animal_base(term)
    for cat, meta in ANIMAL_CATEGORIES.items():
        if base in meta["members"]:
            return cat
    return "other"


# ---------------------------------------------------------------------------
# Bureau assignment
# ---------------------------------------------------------------------------

# Compact bureau code priority: prefer source_office (the originating
# institution carries more weight in the philological tradition); fall back
# to receiver_office. The drehem_extract.OFFICE codes are C / D / S / X.

OFFICE_TO_BUREAU = {
    "Chief Official":          "C",
    "Disbursal":               "D",
    "Disbursal-NakabtumA":     "D",
    "Disbursal-NakabtumB":     "D",
    "Disbursal-NippurUr":      "D",
    "Disbursal-RoyalCourt":    "D",
    "Disbursal-Tummal":        "D",
    "Disbursal-ExoticAnimals": "D",
    "Shepherds":               "S",
    "Shepherds-LuNingirsu":    "S",
    "Shepherds-Enlila":        "S",
    "DeadAnimals-Kitchen":     "X",
    "DeadAnimals-Hides":       "X",
}

BUREAU_LABEL_NL = {
    "C": "Hoofdambtenaar (C)",
    "D": "Uitgiftekantoor (D)",
    "S": "Herderskantoor (S)",
    "X": "Kantoor dode dieren (X)",
    "?": "Onbekend",
}
BUREAU_ORDER = ["C", "D", "S", "X", "?"]


def bureau_of(office_str: str) -> str | None:
    """Return single-letter bureau code or None if unmapped."""
    if not office_str:
        return None
    # Some rows have ; combined entries (e.g. "DeadAnimals-Kitchen; Chief
    # Official"). Take the first.
    head = office_str.split(";", 1)[0].strip()
    return OFFICE_TO_BUREAU.get(head)


# ---------------------------------------------------------------------------
# Load the corpus into in-memory tables
# ---------------------------------------------------------------------------

def load_corpus():
    """
    Returns:
        rows: list of dicts with keys
            tablet_id, ruler, year, month, abs_year, period, tx, flow,
            bureau, by_cat (dict cat -> count)
        per_tablet: dict tablet_id -> aggregated row (single most-recent
            ruler/year/period; flow is the dominant flow of its rows;
            bureau likewise; by_cat summed across rows)
    """
    rows = []
    with open(EXTRACTED, "r", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            ruler = normalize_ruler((r.get("ruler") or "").strip())
            if ruler is None:
                continue
            try:
                year = int(r.get("regnal_year") or 0)
            except ValueError:
                year = 0
            if year <= 0:
                continue
            try:
                month = int(r.get("month_number") or 0)
            except ValueError:
                month = 0

            tx = (r.get("transaction_type") or "").strip()
            flow = flow_of(tx)

            # Bureau: prefer source_office, fall back to receiver_office.
            b = bureau_of(r.get("source_office") or "") or bureau_of(r.get("receiver_office") or "")

            # Tally categories from animals_detail.
            bc = Counter()
            for n, term in parse_animals(r.get("animals_detail") or ""):
                bc[animal_category(term)] += n
            if not bc:
                continue

            rows.append({
                "tablet_id": (r.get("tablet_id") or "").strip(),
                "designation": (r.get("designation") or "").strip(),
                "ruler":  ruler,
                "year":   year,
                "month":  month,
                "abs_year": absolute_year(ruler, year),
                "period": period_label(ruler, year),
                "tx":     tx,
                "flow":   flow,
                "bureau": b or "?",
                "by_cat": dict(bc),
            })

    # Aggregate to per-tablet rows. A tablet's "ruler/year/period" is taken
    # from its most-attested row (max count, ties broken by first seen).
    by_id = defaultdict(list)
    for row in rows:
        by_id[row["tablet_id"]].append(row)

    per_tablet = {}
    for tid, group in by_id.items():
        bc = Counter()
        for g in group:
            bc.update(g["by_cat"])
        # representative row (largest single transaction)
        rep = max(group, key=lambda g: sum(g["by_cat"].values()))
        per_tablet[tid] = {
            "tablet_id":   tid,
            "designation": rep["designation"],
            "ruler":       rep["ruler"],
            "year":        rep["year"],
            "abs_year":    rep["abs_year"],
            "period":      rep["period"],
            "flow":        rep["flow"],
            "bureau":      rep["bureau"],
            "by_cat":      dict(bc),
            "total":       sum(bc.values()),
        }
    return rows, per_tablet


# ---------------------------------------------------------------------------
# Reign-axis helpers (used by figs 1 and 3)
# ---------------------------------------------------------------------------

def reign_axis_setup(ax, x_min=None, x_max=None):
    """
    Lay out X axis with absolute-year ticks and reign-block bands.

    Returns the (offset_dict, tick_positions, tick_labels).
    """
    offsets = {}
    cum = 0
    for n, _, ln in RULER_ORDER:
        offsets[n] = cum
        cum += ln
    total = cum

    if x_min is None:
        x_min = 26  # Š.26
    if x_max is None:
        x_max = offsets["Ibbi-Suen"] + 8  # IS.08

    # Reign bands (alternating background)
    for i, (n, abbr, ln) in enumerate(RULER_ORDER):
        x0 = offsets[n]
        x1 = x0 + ln
        # Trim to view
        if x1 < x_min or x0 > x_max:
            continue
        if i % 2 == 1:
            ax.axvspan(x0, x1, color="#f3f4f6", zorder=0)
        # Reign label, pinned to the centre of the band but only if visible.
        cx = max(x0, x_min) + (min(x1, x_max) - max(x0, x_min)) / 2
        ax.text(cx, 1.02, abbr, transform=ax.get_xaxis_transform(),
                ha="center", va="bottom", fontsize=9, fontweight="bold",
                color="#374151")

    ax.set_xlim(x_min, x_max)

    # Tick labels: every 5 absolute years.
    ticks, labels = [], []
    for n, abbr, ln in RULER_ORDER:
        for y in range(1, ln + 1):
            ax_pos = offsets[n] + y
            if ax_pos < x_min or ax_pos > x_max:
                continue
            if y % 5 == 0 or y == 1:
                ticks.append(ax_pos)
                labels.append(f"{abbr}.{y:02d}")
    ax.set_xticks(ticks)
    ax.set_xticklabels(labels, rotation=45, ha="right", fontsize=8)

    return offsets


# ---------------------------------------------------------------------------
# Figure 1: Bronattestiekaart van het corpus
# ---------------------------------------------------------------------------

def figure1(rows, per_tablet):
    """Three stacked panels sharing the X axis.

    Panel 1: tablet count per regnal year (all flows).
    Panel 2: animals per regnal year, in+out only (the academically-defensible
             count, after dropping inter-bureau transfers and sza3-bi-ta
             sublines that double-count).
    Panel 3: animals per regnal year, internal-flow only, as a counter-panel
             that exposes the magnitude of the bookkeeping inflation.
    """
    tablets_by_year = Counter()
    for t in per_tablet.values():
        tablets_by_year[t["abs_year"]] += 1

    in_out_by_year = Counter()
    internal_by_year = Counter()
    for r in rows:
        n = sum(r["by_cat"].values())
        if r["flow"] in ("in", "out"):
            in_out_by_year[r["abs_year"]] += n
        elif r["flow"] == "internal":
            internal_by_year[r["abs_year"]] += n

    fig, (ax_t, ax_e, ax_i) = plt.subplots(
        3, 1, figsize=(11, 7), sharex=True,
        gridspec_kw={"height_ratios": [1, 1.1, 1.1], "hspace": 0.22},
    )
    for ax in (ax_t, ax_e, ax_i):
        reign_axis_setup(ax)

    xs = sorted(set(tablets_by_year) | set(in_out_by_year) | set(internal_by_year))

    ax_t.bar(xs, [tablets_by_year[x] for x in xs],
             width=0.8, color="#374151", edgecolor="none")
    ax_e.bar(xs, [in_out_by_year[x] for x in xs],
             width=0.8, color="#0072B2", edgecolor="none")
    ax_i.bar(xs, [internal_by_year[x] for x in xs],
             width=0.8, color="#9CA3AF", edgecolor="none")

    ax_t.set_ylabel("Aantal tabletten\n(alle stromen)")
    ax_e.set_ylabel("Aantal dieren\nin+uit (extern)")
    ax_i.set_ylabel("Aantal dieren\nintern (bijhouding)")
    ax_i.set_xlabel("Regnaaljaar")

    ax_t.set_title(
        "Figuur 1. Bronattestiekaart: tabletten en dieren per regnaaljaar (Š.26 tot IS.08)",
        loc="left", pad=20,
    )

    n_t = sum(tablets_by_year.values())
    n_e = sum(in_out_by_year.values())
    n_i = sum(internal_by_year.values())
    ax_t.text(0.99, 0.95, f"N = {n_t:,} tabletten met dieren",
              transform=ax_t.transAxes, ha="right", va="top",
              fontsize=8, color="#6b7280")
    ax_e.text(0.99, 0.95, f"N = {n_e:,} dieren (mu-kux + ba-zi/ba-an-zi)",
              transform=ax_e.transAxes, ha="right", va="top",
              fontsize=8, color="#6b7280")
    ax_i.text(0.99, 0.95, f"N = {n_i:,} dieren (i3-dab5, szu ba-ti, sza3-bi-ta, nig2-ka9)",
              transform=ax_i.transAxes, ha="right", va="top",
              fontsize=8, color="#6b7280")

    fig.subplots_adjust(bottom=0.14)
    fig.text(
        0.5, 0.02,
        "Bron: eigen extractie uit CDLI ATF. Bovenste paneel telt elk gedateerd tablet met dierenattestaties één keer. "
        "Tweede paneel toont alleen externe stromen (intake en uitgifte) en is de basis voor de inhoudelijke analyse. "
        "Derde paneel toont interne stromen apart; deze bevatten dezelfde dieren tweemaal of vaker doordat zij tussen "
        "rekeningen worden verschoven (i3-dab5, szu ba-ti) of in nig2-ka9 jaaroverzichten worden samengevoegd.",
        ha="center", fontsize=7.5, color="#6b7280", wrap=True,
    )

    save(fig, "fig1_bronattestiekaart")


# ---------------------------------------------------------------------------
# Figure 2: Compositie per regering
# ---------------------------------------------------------------------------

def figure2(per_tablet, flow_filter="external"):
    """Horizontal stacked bars (% share) of super-categories per king."""
    by_ruler_super = defaultdict(Counter)
    by_ruler_total = Counter()
    for t in per_tablet.values():
        if flow_filter == "external" and t["flow"] not in ("in", "out"):
            continue
        for cat, n in t["by_cat"].items():
            by_ruler_super[t["ruler"]][SUPER_OF[cat]] += n
            by_ruler_total[t["ruler"]] += n

    rulers = [n for n, _, _ in RULER_ORDER]

    fig, ax = plt.subplots(figsize=(10, 4))
    y_pos = np.arange(len(rulers))[::-1]  # top = Šulgi, bottom = Ibbi-Suen

    left = np.zeros(len(rulers))
    for s in SUPER_ORDER:
        widths = []
        for r in rulers:
            tot = by_ruler_total[r]
            widths.append(by_ruler_super[r][s] / tot * 100 if tot else 0)
        widths = np.array(widths)
        ax.barh(y_pos, widths, left=left, color=PALETTE[s],
                edgecolor="white", linewidth=0.6, label=SUPER_LABEL_NL[s])
        left += widths

    # Right-side annotation: absolute totals per king.
    for yi, r in zip(y_pos, rulers):
        tot = by_ruler_total[r]
        ax.text(101, yi, f"  N = {tot:,}", va="center", ha="left",
                fontsize=8, color="#6b7280")

    ax.set_yticks(y_pos)
    ax.set_yticklabels([RULER_DUTCH[r] for r in rulers])
    ax.set_xlim(0, 100)
    ax.set_xticks([0, 25, 50, 75, 100])
    ax.set_xticklabels(["0%", "25%", "50%", "75%", "100%"])
    ax.set_xlabel("Aandeel van de gemeten dieren")
    ax.set_title(
        "Figuur 2. Compositie van geattesteerde dieren per regering (in+uit, gefilterd)",
        loc="left", pad=14,
    )

    ax.legend(loc="lower center", bbox_to_anchor=(0.5, -0.30),
              ncol=4, fontsize=8)

    fig.text(
        0.5, -0.20,
        "Filter: stromen van het type mu-kux(DU) (in) en ba-zi/ba-an-zi (uit). "
        "Interne overdrachten (i3-dab5, szu ba-ti) zijn uitgesloten om dubbeltelling te voorkomen.",
        ha="center", fontsize=7.5, color="#6b7280", wrap=True,
    )

    save(fig, "fig2_compositie_per_regering")

    # Eight-way appendix variant -------------------------------------------
    by_ruler_8 = defaultdict(Counter)
    for t in per_tablet.values():
        if flow_filter == "external" and t["flow"] not in ("in", "out"):
            continue
        for cat, n in t["by_cat"].items():
            by_ruler_8[t["ruler"]][cat] += n

    fig, ax = plt.subplots(figsize=(10, 4))
    left = np.zeros(len(rulers))
    for c in CAT_ORDER_8:
        widths = []
        for r in rulers:
            tot = sum(by_ruler_8[r].values())
            widths.append(by_ruler_8[r][c] / tot * 100 if tot else 0)
        widths = np.array(widths)
        ax.barh(y_pos, widths, left=left, color=PALETTE[c],
                edgecolor="white", linewidth=0.6, label=CAT_LABEL_NL[c])
        left += widths

    for yi, r in zip(y_pos, rulers):
        tot = sum(by_ruler_8[r].values())
        ax.text(101, yi, f"  N = {tot:,}", va="center", ha="left",
                fontsize=8, color="#6b7280")

    ax.set_yticks(y_pos)
    ax.set_yticklabels([RULER_DUTCH[r] for r in rulers])
    ax.set_xlim(0, 100)
    ax.set_xticks([0, 25, 50, 75, 100])
    ax.set_xticklabels(["0%", "25%", "50%", "75%", "100%"])
    ax.set_xlabel("Aandeel van de gemeten dieren")
    ax.set_title(
        "Figuur 2 (bijlage). Acht-weg compositie per regering",
        loc="left", pad=14,
    )
    ax.legend(loc="lower center", bbox_to_anchor=(0.5, -0.36),
              ncol=4, fontsize=8)

    fig.subplots_adjust(bottom=0.32)

    save(fig, "fig2_compositie_per_regering_8way")


# ---------------------------------------------------------------------------
# Figure 3: Dieren per tablet, per categorie, in de tijd
# ---------------------------------------------------------------------------

def figure3(rows, per_tablet, flow_filter="external"):
    """Small multiples: animals per attested tablet, by category, by year."""
    # Per (year, category): sum animals; per year: count distinct tablets.
    animals = defaultdict(Counter)  # year -> cat -> count
    tablets_year = Counter()
    seen = set()
    for r in rows:
        if flow_filter == "external" and r["flow"] not in ("in", "out"):
            continue
        for cat, n in r["by_cat"].items():
            animals[r["abs_year"]][cat] += n
        key = (r["tablet_id"], r["abs_year"])
        if key not in seen:
            tablets_year[r["abs_year"]] += 1
            seen.add(key)

    fig, axes = plt.subplots(
        4, 2, figsize=(11, 9), sharex=True,
        gridspec_kw={"hspace": 0.55, "wspace": 0.18},
    )
    axes = axes.flatten()

    for ax, cat in zip(axes, CAT_ORDER_8):
        reign_axis_setup(ax)
        xs = sorted(animals.keys())
        ys = []
        for x in xs:
            n_tab = tablets_year[x]
            ys.append(animals[x][cat] / n_tab if n_tab else 0)
        ax.bar(xs, ys, width=0.8, color=PALETTE[cat], edgecolor="none")
        ax.set_title(CAT_LABEL_NL[cat], fontsize=10, loc="left")
        ax.set_ylabel("Per tablet", fontsize=8)
        ax.tick_params(axis="y", labelsize=8)

    for ax in axes[-2:]:
        ax.set_xlabel("Regnaaljaar")

    fig.suptitle(
        "Figuur 3. Gemiddeld aantal dieren per geattesteerd tablet, per categorie en regnaaljaar",
        fontsize=12, fontweight="bold", x=0.02, ha="left", y=1.00,
    )

    fig.text(
        0.5, -0.02,
        "Genormaliseerd naar het aantal tabletten in dat jaar, om bewaarbias uit het patroon te halen. "
        "Filter: in+uit (mu-kux + ba-zi).",
        ha="center", fontsize=8, color="#6b7280", wrap=True,
    )

    save(fig, "fig3_per_tablet_smallmultiples")


# ---------------------------------------------------------------------------
# Figure 4: Outlier-diagnose
# ---------------------------------------------------------------------------

def figure4(per_tablet, flow_filter="external"):
    """
    Boxplot of animals-per-tablet for each category. Y axis log because
    distributions span four orders of magnitude. Outlier points are visible
    as the ringed markers; the most extreme tablet per category is labelled
    with its CDLI designation.
    """
    by_cat = {c: [] for c in CAT_ORDER_8}
    by_cat_id = {c: [] for c in CAT_ORDER_8}  # parallel: (count, designation)

    for t in per_tablet.values():
        if flow_filter == "external" and t["flow"] not in ("in", "out"):
            continue
        for cat, n in t["by_cat"].items():
            if n <= 0:
                continue
            by_cat[cat].append(n)
            by_cat_id[cat].append((n, t["designation"] or t["tablet_id"]))

    fig, ax = plt.subplots(figsize=(11, 5.5))

    positions = list(range(1, len(CAT_ORDER_8) + 1))
    data = [by_cat[c] for c in CAT_ORDER_8]

    bp = ax.boxplot(
        data, positions=positions, widths=0.6, vert=True,
        patch_artist=True, showfliers=True,
        flierprops=dict(marker="o", markersize=3, markerfacecolor="none",
                        markeredgecolor="#374151", alpha=0.6),
        medianprops=dict(color="black", linewidth=1.4),
        whiskerprops=dict(color="#6b7280", linewidth=0.8),
        capprops=dict(color="#6b7280", linewidth=0.8),
    )
    for patch, cat in zip(bp["boxes"], CAT_ORDER_8):
        patch.set_facecolor(PALETTE[cat])
        patch.set_edgecolor("#374151")
        patch.set_alpha(0.85)

    ax.set_yscale("log")
    ax.set_ylim(0.7, max((max(d) for d in data if d), default=10) * 2)
    ax.set_ylabel("Aantal dieren per tablet (log)")
    ax.set_xticks(positions)
    ax.set_xticklabels([CAT_LABEL_NL[c] for c in CAT_ORDER_8],
                       rotation=30, ha="right")

    # Annotate the single most extreme tablet per category.
    for pos, cat in zip(positions, CAT_ORDER_8):
        if not by_cat_id[cat]:
            continue
        top = max(by_cat_id[cat], key=lambda x: x[0])
        ax.annotate(
            f"{top[1]}  ({top[0]:,})",
            xy=(pos, top[0]),
            xytext=(8, 0), textcoords="offset points",
            fontsize=7.5, color="#374151", va="center",
        )

    ax.set_title(
        "Figuur 4. Outlier-diagnose: verdeling van dieren per tablet (log y)",
        loc="left", pad=14,
    )
    fig.subplots_adjust(bottom=0.30)
    fig.text(
        0.5, 0.02,
        "Boxplot per categorie. De punten boven de bovenste 'whisker' zijn outliers (Tukey, 1.5 x IQR). "
        "Het hoogste tablet per categorie is gelabeld met zijn publicatie-designatie.",
        ha="center", fontsize=8, color="#6b7280", wrap=True,
    )

    save(fig, "fig4_outliers_boxplot")


# ---------------------------------------------------------------------------
# Figure 5: Compositie per bureau (heatmap)
# ---------------------------------------------------------------------------

def figure5(per_tablet, flow_filter="external"):
    """
    Heatmap of bureau (rows) x animal category (columns), values are share
    within each bureau (% of that bureau's total animals). Viridis colourmap.
    Bureaus are ordered by total throughput; categories by overall total.
    """
    bureau_cat = defaultdict(Counter)
    for t in per_tablet.values():
        if flow_filter == "external" and t["flow"] not in ("in", "out"):
            continue
        for cat, n in t["by_cat"].items():
            bureau_cat[t["bureau"]][cat] += n

    # Skip the unknown bucket from the main figure if it dwarfs the rest;
    # keep it last regardless.
    bureaus = [b for b in BUREAU_ORDER if b in bureau_cat]
    cats = CAT_ORDER_8

    M = np.zeros((len(bureaus), len(cats)))
    for i, b in enumerate(bureaus):
        tot = sum(bureau_cat[b].values())
        if tot == 0:
            continue
        for j, c in enumerate(cats):
            M[i, j] = bureau_cat[b][c] / tot * 100

    fig, ax = plt.subplots(figsize=(11, 4.6))
    im = ax.imshow(M, aspect="auto", cmap="viridis", vmin=0,
                   vmax=max(M.max(), 1))

    ax.set_xticks(range(len(cats)))
    ax.set_xticklabels([CAT_LABEL_NL[c] for c in cats],
                       rotation=30, ha="right")

    # Y tick labels: bureau name with sample size on a second line.
    ytick_labels = []
    for b in bureaus:
        tot = sum(bureau_cat[b].values())
        ytick_labels.append(f"{BUREAU_LABEL_NL[b]}\nN = {tot:,}")
    ax.set_yticks(range(len(bureaus)))
    ax.set_yticklabels(ytick_labels)

    # Cell text (always readable: white on dark, dark on light).
    for i in range(M.shape[0]):
        for j in range(M.shape[1]):
            v = M[i, j]
            if v < 0.5:
                continue
            color = "white" if v < M.max() * 0.55 else "#0a0f12"
            ax.text(j, i, f"{v:.0f}%", ha="center", va="center",
                    fontsize=8, color=color)

    cbar = fig.colorbar(im, ax=ax, fraction=0.035, pad=0.02)
    cbar.set_label("Aandeel binnen bureau (%)", fontsize=9)

    ax.set_title(
        "Figuur 5. Compositie per bureau, als aandeel binnen het bureau",
        loc="left", pad=14,
    )
    fig.subplots_adjust(bottom=0.30)
    fig.text(
        0.5, 0.02,
        "Toewijzing van bureau via source_office (zo niet beschikbaar: receiver_office). "
        "OFFICIALS_TO_OFFICE-mapping (Tsouparopoulou 2013, Liu 2019). Filter: in+uit.",
        ha="center", fontsize=7.5, color="#6b7280", wrap=True,
    )

    save(fig, "fig5_bureau_compositie_heatmap")


# ---------------------------------------------------------------------------
# Save helper (PNG + SVG)
# ---------------------------------------------------------------------------

def save(fig, stem: str):
    png = OUT_DIR / f"{stem}.png"
    svg = OUT_DIR / f"{stem}.svg"
    fig.savefig(png, bbox_inches="tight")
    fig.savefig(svg, bbox_inches="tight")
    plt.close(fig)
    print(f"  wrote {png.relative_to(HERE)}")
    print(f"  wrote {svg.relative_to(HERE)}")


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main():
    print("Loading corpus ...")
    rows, per_tablet = load_corpus()

    total_animals = sum(sum(t["by_cat"].values()) for t in per_tablet.values())
    print(f"  rows with animals: {len(rows):,}")
    print(f"  unique tablets:    {len(per_tablet):,}")
    print(f"  total animals:     {total_animals:,}")

    print("\nFigure 1 ...");  figure1(rows, per_tablet)
    print("\nFigure 2 ...");  figure2(per_tablet)
    print("\nFigure 3 ...");  figure3(rows, per_tablet)
    print("\nFigure 4 ...");  figure4(per_tablet)
    print("\nFigure 5 ...");  figure5(per_tablet)

    print(f"\nAll figures written to {OUT_DIR.relative_to(HERE)}/")


if __name__ == "__main__":
    main()
