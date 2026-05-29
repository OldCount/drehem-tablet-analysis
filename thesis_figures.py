#!/usr/bin/env python3
"""
Thesis Figures for Puzriš-Dagan Quantitative Analysis
======================================================
Generates publication-ready visualizations for the bachelor thesis.
All figures use a consistent visual language, colorblind-safe palettes,
and follow academic visualization standards.

Output: PDF + PNG (300 dpi) in figures/ subdirectory
"""

import csv
import os
from collections import Counter, defaultdict
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import matplotlib.ticker as mticker
from matplotlib.patches import FancyBboxPatch
import numpy as np

# ============================================================
# GLOBAL STYLE CONFIGURATION
# ============================================================
FIGURE_DIR = 'figures'
os.makedirs(FIGURE_DIR, exist_ok=True)

# Consistent font: Palatino for a humanities thesis
plt.rcParams.update({
    'font.family': 'serif',
    'font.serif': ['Palatino', 'Georgia', 'Times New Roman'],
    'font.size': 9,
    'axes.titlesize': 11,
    'axes.labelsize': 10,
    'xtick.labelsize': 8,
    'ytick.labelsize': 8,
    'legend.fontsize': 8,
    'figure.dpi': 300,
    'savefig.dpi': 300,
    'savefig.bbox': 'tight',
    'axes.spines.top': False,
    'axes.spines.right': False,
    'axes.linewidth': 0.6,
    'xtick.major.width': 0.5,
    'ytick.major.width': 0.5,
    'lines.linewidth': 1.2,
    'patch.linewidth': 0.4,
    'legend.frameon': False,
    'figure.facecolor': 'white',
    'axes.facecolor': 'white',
    'text.color': '#1a1a1a',
    'axes.labelcolor': '#1a1a1a',
    'xtick.color': '#333333',
    'ytick.color': '#333333',
})

# ============================================================
# COLORBLIND-SAFE PALETTES
# Using Paul Tol's qualitative palette (accessible, distinct in B&W)
# ============================================================

# Ruler palette: chronological warmth gradient (cool→warm = early→late)
RULER_COLORS = {
    'Šulgi':      '#4477AA',  # Blue
    'Amar-Suen':  '#228833',  # Green
    'Šū-Suen':    '#CCBB44',  # Yellow-gold
    'Ibbi-Suen':  '#EE6677',  # Rose
}

# Ruler display names (for Dutch thesis)
RULER_LABELS = {
    'Šulgi':      'Šulgi',
    'Amar-Suen':  'Amar-Suena',
    'Šū-Suen':    'Šū-Sîn',
    'Ibbi-Suen':  'Ibbi-Sîn',
}

# Animal palette: perceptually distinct, works in greyscale
ANIMAL_COLORS = {
    'Ovine':  '#4477AA',  # Blue
    'Caprine': '#66CCEE',  # Cyan
    'Bovine': '#AA3377',  # Purple-red
    'Other':  '#BBBBBB',  # Grey
}

# Animal hatching for B&W fallback (sparse patterns — must stay readable)
ANIMAL_HATCHES = {
    'Ovine':  '',       # Solid (largest category, no pattern needed)
    'Caprine': '//',    # Sparse diagonal
    'Bovine': '..',     # Sparse dots
    'Other':  'xx',     # Sparse cross
}

# Bureau palette
BUREAU_COLORS = {
    'Chief Official':       '#4477AA',
    'Disbursal':            '#228833',
    'Shepherds':            '#CCBB44',
    'Dead Animals':         '#EE6677',
    'Unknown':              '#BBBBBB',
}

# ============================================================
# DATA LOADING
# ============================================================

def load_data():
    """Load and return the extracted CSV as a list of dicts."""
    tablets = []
    with open('drehem_extracted.csv', 'r') as f:
        reader = csv.DictReader(f)
        for row in reader:
            tablets.append(row)
    return tablets

def clean_daily(tablets, max_animals=500):
    """Filter to clean daily tablets (no summary flags, within count limit)."""
    return [t for t in tablets
            if t['has_summary_line'] == '0'
            and t['has_sza3_bi_ta'] == '0'
            and t['total_animals_certain']
            and 0 < int(t['total_animals_certain']) <= max_animals
            and t['ruler']
            and t['regnal_year']]

def ruler_year_sort_key(ruler, year):
    """Return a sortable integer for chronological ordering."""
    ruler_order = {'Šulgi': 0, 'Amar-Suen': 1000, 'Šū-Suen': 2000, 'Ibbi-Suen': 3000}
    try:
        return ruler_order.get(ruler, 9000) + int(year)
    except:
        return 9999

def year_label(ruler, year):
    """Short label: Š.47, AS.5, etc."""
    abbrev = {'Šulgi': 'Š', 'Amar-Suen': 'AS', 'Šū-Suen': 'ŠS', 'Ibbi-Suen': 'IS'}
    return f"{abbrev.get(ruler, '?')}.{year}"


# ============================================================
# FIGURE 1: Temporal Coverage
# ============================================================

def figure1_temporal_coverage(tablets):
    """
    Bar chart of tablets per year + line overlay of avg animals per tablet.
    Shows both the density of evidence and the stability of tablet content.
    """
    clean = clean_daily(tablets)

    # Aggregate by ruler-year
    yearly = defaultdict(lambda: {'tablets': 0, 'animals': 0})
    for t in clean:
        key = (t['ruler'], t['regnal_year'])
        yearly[key]['tablets'] += 1
        yearly[key]['animals'] += int(t['total_animals_certain'])

    # Sort chronologically
    sorted_keys = sorted(yearly.keys(), key=lambda k: ruler_year_sort_key(k[0], k[1]))

    # Filter to active period (Š.33 onwards, at least 10 tablets)
    sorted_keys = [k for k in sorted_keys if yearly[k]['tablets'] >= 10]

    labels = [year_label(k[0], k[1]) for k in sorted_keys]
    counts = [yearly[k]['tablets'] for k in sorted_keys]
    avgs = [yearly[k]['animals'] / yearly[k]['tablets'] for k in sorted_keys]
    colors = [RULER_COLORS.get(k[0], '#999999') for k in sorted_keys]

    # Figure: wide aspect for time series
    fig, ax1 = plt.subplots(figsize=(7.5, 3.2))

    x = np.arange(len(labels))
    bars = ax1.bar(x, counts, color=colors, width=0.75, edgecolor='white',
                   linewidth=0.3, zorder=2)

    ax1.set_ylabel('Tablets per year', color='#333333')
    ax1.set_xlabel('')
    ax1.set_xticks(x)
    ax1.set_xticklabels(labels, rotation=55, ha='right', fontsize=6.5)
    ax1.set_ylim(0, max(counts) * 1.15)

    # Light horizontal gridlines only
    ax1.yaxis.grid(True, alpha=0.2, linewidth=0.4, color='#888888')
    ax1.set_axisbelow(True)

    # Second axis: average animals per tablet
    # Only show line for years with >=50 tablets (stable estimate)
    ax2 = ax1.twinx()
    avgs_masked = [a if c >= 50 else np.nan for a, c in zip(avgs, counts)]
    ax2.plot(x, avgs_masked, color='#1a1a1a', linewidth=1.3, zorder=3,
             marker='o', markersize=2.5, markerfacecolor='#1a1a1a',
             markeredgewidth=0)
    ax2.set_ylabel('Mean animals per tablet', color='#1a1a1a')
    ax2.set_ylim(0, max(a for a in avgs_masked if a is not np.nan) * 1.3)
    ax2.spines['right'].set_visible(True)
    ax2.spines['right'].set_linewidth(0.6)

    # Reign demarcation lines
    reign_boundaries = []
    prev_ruler = None
    for i, (ruler, year) in enumerate(sorted_keys):
        if ruler != prev_ruler and prev_ruler is not None:
            reign_boundaries.append(i - 0.5)
        prev_ruler = ruler

    for boundary in reign_boundaries:
        ax1.axvline(x=boundary, color='#555555', linewidth=0.6,
                    linestyle='--', alpha=0.5, zorder=1)

    # Direct reign labels (annotation, not legend)
    # Find midpoint of each reign
    reign_spans = defaultdict(list)
    for i, (ruler, year) in enumerate(sorted_keys):
        reign_spans[ruler].append(i)

    for ruler, indices in reign_spans.items():
        mid = (indices[0] + indices[-1]) / 2
        ax1.text(mid, max(counts) * 1.08, RULER_LABELS.get(ruler, ruler),
                ha='center', va='bottom', fontsize=8, fontstyle='italic',
                color=RULER_COLORS.get(ruler, '#333333'))

    plt.tight_layout()

    for fmt in ['pdf', 'png']:
        fig.savefig(f'{FIGURE_DIR}/fig1_temporal_coverage.{fmt}',
                   facecolor='white', edgecolor='none')
    plt.close(fig)
    print("Figure 1 saved: Temporal coverage")


# ============================================================
# FIGURE 2: Animal Composition Over Time
# ============================================================

def parse_animal_category(detail_str):
    """Parse animals_detail into broad categories with counts."""
    cats = Counter()
    if not detail_str:
        return cats

    # Terms determined by prefix matching (longest first avoids false hits)
    ovine_prefixes = ['udu', 'u8', 'sila4', 'gukkal', '|U8+HUL2|', '|u8+hul2|']
    caprine_prefixes = ['masz2', 'ud5', 'kir11']
    bovine_prefixes = ['gu4', 'ab2', 'amar']

    for entry in detail_str.split(', '):
        if '×' not in entry:
            continue
        parts = entry.split('×', 1)
        try:
            count = int(parts[0])
        except:
            continue
        animal = parts[1].strip()

        # Strip trailing modifiers for matching
        base = animal.lower()

        # Check category by prefix matching
        matched = False
        for prefix in ovine_prefixes:
            if base == prefix or base.startswith(prefix + '-') or base.startswith(prefix):
                cats['Ovine'] += count
                matched = True
                break
        if not matched:
            for prefix in caprine_prefixes:
                if base == prefix or base.startswith(prefix + '-') or base.startswith(prefix):
                    cats['Caprine'] += count
                    matched = True
                    break
        if not matched:
            for prefix in bovine_prefixes:
                if base == prefix or base.startswith(prefix + '-') or base.startswith(prefix):
                    cats['Bovine'] += count
                    matched = True
                    break
        if not matched:
            cats['Other'] += count

    return cats


def figure2_animal_composition(tablets):
    """
    Stacked proportional bar chart: animal species composition by year.
    Demonstrates that relative proportions are stable across time,
    supporting the use of ratio-based analysis.
    """
    clean = clean_daily(tablets)

    # Aggregate by ruler-year
    yearly_cats = defaultdict(lambda: Counter())
    for t in clean:
        key = (t['ruler'], t['regnal_year'])
        cats = parse_animal_category(t['animals_detail'])
        for cat, count in cats.items():
            yearly_cats[key][cat] += count

    # Sort and filter — require at least 1000 identified animals for stable proportions
    # This keeps only well-attested years (roughly Š.43 onwards)
    sorted_keys = sorted(yearly_cats.keys(), key=lambda k: ruler_year_sort_key(k[0], k[1]))
    sorted_keys = [k for k in sorted_keys if sum(yearly_cats[k].values()) >= 1000]

    labels = [year_label(k[0], k[1]) for k in sorted_keys]

    categories = ['Bovine', 'Caprine', 'Ovine', 'Other']  # Stack from bottom
    cat_labels_nl = {'Ovine': 'Sheep (udu, sila)',
                     'Caprine': 'Goat (masz, ud)',
                     'Bovine': 'Cattle (gu, ab)',
                     'Other': 'Other (birds, equids, wild game)'}

    # Compute proportions
    proportions = {cat: [] for cat in categories}
    sample_sizes = []
    for key in sorted_keys:
        total = sum(yearly_cats[key].values())
        sample_sizes.append(total)
        for cat in categories:
            proportions[cat].append(yearly_cats[key].get(cat, 0) / total * 100 if total > 0 else 0)

    # Stacked bar chart
    fig, ax = plt.subplots(figsize=(7.5, 3.5))
    x = np.arange(len(labels))

    bottom = np.zeros(len(labels))
    for cat in categories:
        vals = np.array(proportions[cat])
        bars = ax.bar(x, vals, bottom=bottom, width=0.8,
                     color=ANIMAL_COLORS[cat],
                     hatch=ANIMAL_HATCHES[cat],
                     edgecolor='#666666', linewidth=0.15,
                     label=cat_labels_nl[cat],
                     zorder=2)
        bottom += vals

    ax.set_ylabel('Proportion (%)')
    ax.set_ylim(0, 100)
    ax.set_xticks(x)
    ax.set_xticklabels(labels, rotation=55, ha='right', fontsize=6.5)

    # Reference lines at key percentages
    for pct in [25, 50, 75]:
        ax.axhline(y=pct, color='#cccccc', linewidth=0.3, zorder=1)

    # Reign boundaries
    prev_ruler = None
    for i, (ruler, year) in enumerate(sorted_keys):
        if ruler != prev_ruler and prev_ruler is not None:
            ax.axvline(x=i - 0.5, color='#555555', linewidth=0.6,
                      linestyle='--', alpha=0.5, zorder=1)
        prev_ruler = ruler

    # Mean ratio annotation on right side
    all_bovine = sum(proportions['Bovine']) / len(proportions['Bovine'])
    all_caprine = sum(proportions['Caprine']) / len(proportions['Caprine'])
    all_ovine = sum(proportions['Ovine']) / len(proportions['Ovine'])
    all_other = sum(proportions['Other']) / len(proportions['Other'])

    # Annotate mean proportions at right edge (positions match stacked order)
    cumul = 0
    for cat, avg in [('Bovine', all_bovine), ('Caprine', all_caprine),
                     ('Ovine', all_ovine), ('Other', all_other)]:
        mid = cumul + avg / 2
        if avg > 5:
            ax.text(len(labels) + 0.3, mid, f'{avg:.0f}%',
                   va='center', fontsize=7, color=ANIMAL_COLORS[cat],
                   fontweight='bold', clip_on=False)
        cumul += avg

    # Legend at top
    ax.legend(loc='upper center', bbox_to_anchor=(0.5, 1.15), ncol=4,
             handlelength=1.5, handletextpad=0.4, columnspacing=1.0)

    # Sample size annotations below each bar (n=animals)
    for i, n in enumerate(sample_sizes):
        if n >= 1000:
            label = f'{n/1000:.0f}k'
        else:
            label = str(n)
        ax.text(x[i], -3.5, label, ha='center', va='top', fontsize=4.5,
               color='#999999', rotation=0)

    plt.tight_layout()

    for fmt in ['pdf', 'png']:
        fig.savefig(f'{FIGURE_DIR}/fig2_animal_composition.{fmt}',
                   facecolor='white', edgecolor='none')
    plt.close(fig)
    print("Figure 2 saved: Animal composition over time")


# ============================================================
# FIGURE 3: Bureau Transaction Flow
# ============================================================

def simplify_bureau(office):
    """Map detailed bureau names to four-bureau system."""
    if not office:
        return None
    if 'Chief' in office:
        return 'Chief Official'
    if 'Disbursal' in office:
        return 'Disbursal'
    if 'Shepherd' in office:
        return 'Shepherds'
    if 'Dead' in office:
        return 'Dead Animals'
    return None

def figure3_bureau_flow(tablets):
    """
    Matrix heatmap showing animal flow between bureaus.
    Demonstrates the administrative structure: Chief Official as hub,
    with characteristic directional flows.
    """
    clean = clean_daily(tablets)

    # Count flows between bureaus
    bureaus = ['Chief Official', 'Disbursal', 'Shepherds', 'Dead Animals']
    flow = defaultdict(int)

    for t in clean:
        src = simplify_bureau(t['source_office'])
        rcv = simplify_bureau(t['receiver_office'])
        tc = int(t['total_animals_certain'])

        if src and rcv and src != rcv:
            flow[(src, rcv)] += tc

    # Build matrix
    n = len(bureaus)
    matrix = np.zeros((n, n))
    for i, src in enumerate(bureaus):
        for j, rcv in enumerate(bureaus):
            matrix[i, j] = flow.get((src, rcv), 0)

    # Labels
    bureau_labels = ['Chief\nOfficial', 'Disbursal\nOffice', "Shepherds'\nOffice", 'Dead Animals\nOffice']

    fig, ax = plt.subplots(figsize=(4.5, 4.0))

    # Use a sequential colormap (light to dark blue)
    # Log scale for better visibility of smaller flows
    # But zero stays white
    log_matrix = np.where(matrix > 0, np.log10(matrix + 1), 0)

    im = ax.imshow(log_matrix, cmap='Blues', aspect='auto',
                   interpolation='nearest')

    # Annotate each cell with actual count
    for i in range(n):
        for j in range(n):
            val = int(matrix[i, j])
            if val > 0:
                # Choose text color based on background darkness
                text_color = 'white' if log_matrix[i, j] > log_matrix.max() * 0.6 else '#1a1a1a'
                # Format large numbers with k
                if val >= 1000:
                    label = f'{val/1000:.1f}k'
                else:
                    label = str(val)
                ax.text(j, i, label, ha='center', va='center',
                       fontsize=9, fontweight='bold', color=text_color)
            elif i != j:
                ax.text(j, i, '–', ha='center', va='center',
                       fontsize=8, color='#cccccc')

    # Diagonal: self-referencing (within-bureau)
    for i in range(n):
        ax.text(i, i, '—', ha='center', va='center',
               fontsize=10, color='#999999')

    ax.set_xticks(range(n))
    ax.set_xticklabels(bureau_labels, fontsize=8)
    ax.set_yticks(range(n))
    ax.set_yticklabels(bureau_labels, fontsize=8)

    ax.set_xlabel('Receiving bureau', fontsize=9, labelpad=8)
    ax.set_ylabel('Sending bureau', fontsize=9, labelpad=8)

    # Add subtle grid
    for i in range(n + 1):
        ax.axhline(y=i - 0.5, color='white', linewidth=1.5)
        ax.axvline(x=i - 0.5, color='white', linewidth=1.5)

    # Remove broken arrow, use proper annotation instead

    plt.tight_layout()

    for fmt in ['pdf', 'png']:
        fig.savefig(f'{FIGURE_DIR}/fig3_bureau_flow.{fmt}',
                   facecolor='white', edgecolor='none')
    plt.close(fig)
    print("Figure 3 saved: Bureau transaction flow matrix")


# ============================================================
# FIGURE 4: Deity-Month Heatmap (Festival Calendar)
# ============================================================

def figure4_deity_month_heatmap(tablets):
    """
    Heatmap of deity attestation frequency by month.
    Validates against Sallaberger (1993) festival calendar.
    Values shown as ratio to deity's monthly average (1.0 = average).
    """
    clean = clean_daily(tablets)

    # Count deity attestations per month
    deity_month = defaultdict(lambda: Counter())
    for t in clean:
        if not t['divine_recipients'] or not t['month_number']:
            continue
        try:
            month = int(t['month_number'])
        except:
            continue
        if not 1 <= month <= 12:
            continue
        for d in t['divine_recipients'].split('; '):
            d = d.strip()
            deity_month[d][month] += 1

    # Select top deities by total attestations
    deity_totals = {d: sum(deity_month[d].values()) for d in deity_month}
    top_deities_raw = sorted(deity_totals, key=deity_totals.get, reverse=True)[:8]

    # Map raw ATF names to readable names
    deity_name_map = {
        '{d}en-lil2': 'Enlil',
        '{d}nin-lil2': 'Ninlil',
        '{d}inanna': 'Inanna',
        '{d}nanna': 'Nanna',
        '{d}utu': 'Utu',
        '{d}nin-urta': 'Ninurta',
        '{d}nusku': 'Nusku',
        '{d}nin-sun2': 'Ninsun',
        '{d}na-na-a': 'Nanaya',
        '{d}nin-hur-sag': 'Ninḫursag',
    }

    top_deities = [d for d in top_deities_raw if d in deity_name_map][:8]

    # Build ratio matrix: each cell = (count / monthly_average) for that deity
    months = list(range(1, 13))
    month_names = ['I', 'II', 'III', 'IV', 'V', 'VI',
                   'VII', 'VIII', 'IX', 'X', 'XI', 'XII']

    matrix = np.zeros((len(top_deities), 12))
    for i, deity in enumerate(top_deities):
        counts = [deity_month[deity].get(m, 0) for m in months]
        avg = np.mean(counts) if np.mean(counts) > 0 else 1
        for j, c in enumerate(counts):
            matrix[i, j] = c / avg

    deity_labels = [deity_name_map.get(d, d) for d in top_deities]

    # Figure
    fig, ax = plt.subplots(figsize=(6.5, 3.5))

    # Diverging colormap centered at 1.0
    # Clamp range to 0.3-1.7 for visual clarity
    vmin, vmax = 0.4, 1.6
    cmap = plt.cm.RdYlBu_r  # Red (high) - Yellow (neutral) - Blue (low)

    im = ax.imshow(matrix, cmap=cmap, aspect='auto', vmin=vmin, vmax=vmax,
                   interpolation='nearest')

    # Annotate cells
    for i in range(len(top_deities)):
        for j in range(12):
            val = matrix[i, j]
            # Bold for peaks (>1.3x average)
            if val >= 1.3:
                ax.text(j, i, f'{val:.2f}', ha='center', va='center',
                       fontsize=6.5, fontweight='bold', color='white')
            elif val <= 0.6:
                ax.text(j, i, f'{val:.2f}', ha='center', va='center',
                       fontsize=6.5, color='white')
            else:
                ax.text(j, i, f'{val:.2f}', ha='center', va='center',
                       fontsize=6.5, color='#333333')

    ax.set_xticks(range(12))
    ax.set_xticklabels(month_names, fontsize=8)
    ax.set_yticks(range(len(top_deities)))
    ax.set_yticklabels(deity_labels, fontsize=9)
    ax.set_xlabel('Month (Drehem calendar)', fontsize=9)

    # Colorbar
    cbar = fig.colorbar(im, ax=ax, shrink=0.8, pad=0.02)
    cbar.set_label('Ratio to monthly average', fontsize=8)
    cbar.ax.tick_params(labelsize=7)

    # Add cell borders
    for i in range(len(top_deities) + 1):
        ax.axhline(y=i - 0.5, color='white', linewidth=0.8)
    for j in range(13):
        ax.axvline(x=j - 0.5, color='white', linewidth=0.8)

    plt.tight_layout()

    for fmt in ['pdf', 'png']:
        fig.savefig(f'{FIGURE_DIR}/fig4_deity_month_heatmap.{fmt}',
                   facecolor='white', edgecolor='none')
    plt.close(fig)
    print("Figure 4 saved: Deity-month heatmap")


# ============================================================
# FIGURE 5: Niga Quality by Deity
# ============================================================

def figure5_niga_quality(tablets):
    """
    Scatter/bar showing inverse relationship between offering volume
    and niga (fattened) percentage per deity. Novel finding.
    """
    clean = clean_daily(tablets)

    # Count total animals and niga animals per deity
    deity_total = Counter()
    deity_niga = Counter()

    for t in clean:
        if not t['divine_recipients'] or not t['animals_detail']:
            continue
        deities = [d.strip() for d in t['divine_recipients'].split('; ')]
        for entry in t['animals_detail'].split(', '):
            if '×' not in entry:
                continue
            parts = entry.split('×', 1)
            try:
                count = int(parts[0])
                animal = parts[1].strip()
            except:
                continue
            is_niga = 'niga' in animal.lower()
            for deity in deities:
                deity_total[deity] += count
                if is_niga:
                    deity_niga[deity] += count

    deity_name_map = {
        '{d}en-lil2': 'Enlil', '{d}nin-lil2': 'Ninlil',
        '{d}inanna': 'Inanna', '{d}nanna': 'Nanna',
        '{d}utu': 'Utu', '{d}nin-urta': 'Ninurta',
        '{d}nusku': 'Nusku', '{d}nin-sun2': 'Ninsun',
    }

    # Filter to deities with enough data
    deities = [(d, deity_total[d], deity_niga[d] / deity_total[d] * 100)
               for d in deity_name_map if deity_total[d] >= 500]
    deities.sort(key=lambda x: -x[2])  # Sort by niga % descending

    names = [deity_name_map[d[0]] for d in deities]
    totals = [d[1] for d in deities]
    niga_pcts = [d[2] for d in deities]

    fig, ax1 = plt.subplots(figsize=(5.5, 3.5))

    x = np.arange(len(names))

    # Bars: niga percentage (primary message)
    bar_colors = ['#AA3377' if p >= 15 else '#4477AA' if p >= 10 else '#66CCEE'
                  for p in niga_pcts]
    bars = ax1.bar(x, niga_pcts, color=bar_colors, width=0.6,
                   edgecolor='white', linewidth=0.3, zorder=2)
    ax1.set_ylabel('Fattened animals (%)', fontsize=9)
    ax1.set_ylim(0, max(niga_pcts) * 1.25)
    ax1.yaxis.grid(True, alpha=0.15, linewidth=0.4)
    ax1.set_axisbelow(True)

    # Annotate bars with percentage
    for i, (pct, total) in enumerate(zip(niga_pcts, totals)):
        ax1.text(i, pct + 0.5, f'{pct:.1f}%', ha='center', va='bottom',
                fontsize=7, fontweight='bold')

    # Volume annotation below deity name
    ax1.set_xticks(x)
    labels = [f'{n}\n({t/1000:.0f}k animals)' if t >= 1000
              else f'{n}\n({t} animals)'
              for n, t in zip(names, totals)]
    ax1.set_xticklabels(labels, fontsize=7.5)

    plt.tight_layout()

    for fmt in ['pdf', 'png']:
        fig.savefig(f'{FIGURE_DIR}/fig5_niga_quality.{fmt}',
                   facecolor='white', edgecolor='none')
    plt.close(fig)
    print("Figure 5 saved: Niga quality by deity")


# ============================================================
# FIGURE 6: Small Ruminant : Cattle Ratio Over Time
# ============================================================

def figure6_ratio_stability(tablets):
    """
    Line chart showing sheep:cattle ratio per year.
    Demonstrates that relative measures are stable and robust
    despite variation in corpus size. Key methodological argument.
    """
    clean = clean_daily(tablets)

    yearly = defaultdict(lambda: {'ovine': 0, 'caprine': 0, 'bovine': 0, 'tablets': 0})
    for t in clean:
        key = (t['ruler'], t['regnal_year'])
        cats = parse_animal_category(t['animals_detail'])
        yearly[key]['ovine'] += cats.get('Ovine', 0)
        yearly[key]['caprine'] += cats.get('Caprine', 0)
        yearly[key]['bovine'] += cats.get('Bovine', 0)
        yearly[key]['tablets'] += 1

    # Filter to years with enough data
    sorted_keys = sorted(yearly.keys(), key=lambda k: ruler_year_sort_key(k[0], k[1]))
    sorted_keys = [k for k in sorted_keys
                   if yearly[k]['bovine'] >= 20 and yearly[k]['tablets'] >= 30]

    labels = [year_label(k[0], k[1]) for k in sorted_keys]
    sm_cattle = [(yearly[k]['ovine'] + yearly[k]['caprine']) / yearly[k]['bovine']
                 if yearly[k]['bovine'] > 0 else 0 for k in sorted_keys]
    ov_cap = [yearly[k]['ovine'] / yearly[k]['caprine']
              if yearly[k]['caprine'] > 0 else 0 for k in sorted_keys]
    n_animals = [yearly[k]['ovine'] + yearly[k]['caprine'] + yearly[k]['bovine']
                 for k in sorted_keys]
    rulers = [k[0] for k in sorted_keys]

    fig, (ax1, ax2) = plt.subplots(2, 1, figsize=(7, 4.5), sharex=True,
                                    gridspec_kw={'height_ratios': [2, 1],
                                                'hspace': 0.08})

    x = np.arange(len(labels))

    # Top panel: ratios
    # Size markers by sample size (sqrt for area encoding)
    sizes = np.sqrt(np.array(n_animals) / 50)
    sizes = np.clip(sizes, 3, 15)

    ax1.plot(x, sm_cattle, color='#4477AA', linewidth=1.2, zorder=2,
            marker='o', markersize=0)
    # Add properly scaled markers
    for i in range(len(x)):
        ax1.plot(x[i], sm_cattle[i], 'o', color=RULER_COLORS.get(rulers[i], '#999'),
                markersize=sizes[i], markeredgecolor='white', markeredgewidth=0.3,
                zorder=3)

    ax1.set_ylabel('Small ruminant : cattle ratio', fontsize=9)
    ax1.axhline(y=10, color='#999999', linewidth=0.6, linestyle=':',
               label='Sigrist (1992): ~10:1 for erin deliveries', zorder=1)
    ax1.yaxis.grid(True, alpha=0.15, linewidth=0.4)
    ax1.set_axisbelow(True)
    ax1.set_ylim(0, max(sm_cattle) * 1.15)
    ax1.legend(fontsize=7, loc='upper right')

    # Reign boundaries
    prev_ruler = None
    for i, r in enumerate(rulers):
        if r != prev_ruler and prev_ruler is not None:
            ax1.axvline(x=i - 0.5, color='#555555', linewidth=0.5,
                       linestyle='--', alpha=0.4)
            ax2.axvline(x=i - 0.5, color='#555555', linewidth=0.5,
                       linestyle='--', alpha=0.4)
        prev_ruler = r

    # Bottom panel: sample size bars (context for ratio reliability)
    bar_colors = [RULER_COLORS.get(r, '#999') for r in rulers]
    ax2.bar(x, n_animals, color=bar_colors, width=0.7,
           edgecolor='white', linewidth=0.2, alpha=0.6)
    ax2.set_ylabel('Animals\n(sample size)', fontsize=8)
    ax2.set_xticks(x)
    ax2.set_xticklabels(labels, rotation=55, ha='right', fontsize=6.5)
    ax2.yaxis.grid(True, alpha=0.15, linewidth=0.4)
    ax2.set_axisbelow(True)

    plt.tight_layout()

    for fmt in ['pdf', 'png']:
        fig.savefig(f'{FIGURE_DIR}/fig6_ratio_stability.{fmt}',
                   facecolor='white', edgecolor='none')
    plt.close(fig)
    print("Figure 6 saved: Ratio stability over time")


# ============================================================
# MAIN
# ============================================================

if __name__ == '__main__':
    print("Loading data...")
    tablets = load_data()
    print(f"Loaded {len(tablets)} tablets")

    print("\nGenerating Figure 1...")
    figure1_temporal_coverage(tablets)

    print("\nGenerating Figure 2...")
    figure2_animal_composition(tablets)

    print("\nGenerating Figure 3...")
    figure3_bureau_flow(tablets)

    print("\nGenerating Figure 4...")
    figure4_deity_month_heatmap(tablets)

    print("\nGenerating Figure 5...")
    figure5_niga_quality(tablets)

    print("\nGenerating Figure 6...")
    figure6_ratio_stability(tablets)

    print(f"\nAll figures saved to {FIGURE_DIR}/")
