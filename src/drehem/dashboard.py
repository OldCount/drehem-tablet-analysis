#!/usr/bin/env python3
"""
generate_dashboard.py — Build an interactive exploration dashboard for the
Puzris-Dagan corpus.

Reads drehem_extracted.csv, computes all aggregations, and outputs a
self-contained thesis_dashboard.html with Chart.js visualisations.

Usage:
    python3 generate_dashboard.py          # generates thesis_dashboard.html
    python3 generate_dashboard.py --open   # generates and opens in browser
"""

import csv
import json
import math
import re
import statistics
import sys
import webbrowser
from collections import Counter, defaultdict
from pathlib import Path

from drehem import config

EXTRACTED = config.EXTRACTED_CSV
OUTPUT = config.WEB_DIR / "thesis_dashboard.html"

# ── Ruler normalisation ──────────────────────────────────────────────────────

RULER_ORDER = [
    ("Šulgi",     "Š",  48),
    ("Amar-Suen", "AS",  9),
    ("Šū-Suen",   "ŠS",  9),
    ("Ibbi-Suen", "IS", 24),
]
ALIAS = {"Shulgi": "Šulgi", "Su-Suen": "Šū-Suen", "mar-Suen": "Amar-Suen"}
RULER_SET = {n for n, _, _ in RULER_ORDER}
ABBR = {n: a for n, a, _ in RULER_ORDER}


def norm_ruler(name):
    if name in RULER_SET:
        return name
    return ALIAS.get(name)


def abs_year(ruler, year):
    off = 0
    for n, _, ln in RULER_ORDER:
        if n == ruler:
            return off + year
        off += ln
    return -1


def period_label(ruler, year):
    return f"{ABBR[ruler]}.{year:02d}"


# ── Animal categorisation ────────────────────────────────────────────────────

ANIMAL_RE = re.compile(r"(?:\[imp:(\d+)\]|(\d+))\s*[×x]\s*([^,]+)")

CAT_MEMBERS = {
    "sheep":   {"udu", "u8", "udu-nita", "udu-nita2", "gukkal",
                "kun-gid2", "|U8+HUL2|"},
    "lamb":    {"sila4", "kir11"},
    "goat":    {"masz2", "ud5", "masz2-gal"},
    "cattle":  {"gu4", "ab2"},
    "calf":    {"amar"},
    "equid":   {"ansze", "kunga2", "dusu2", "dusu2-nita2", "dusu2-munus",
                "dur3", "eme6"},
    "gazelle": {"masz-da3", "masz-da3-nita2"},
    "bird":    {"muszen", "buru4{muszen}", "buru5{muszen}", "tu-gur4{muszen}",
                "ir7{muszen}", "uz-tur", "buru5{muszen}-gi"},
    "wild":    {"am", "am-si", "pirig", "pirig-tur", "ur-mah", "ur-bar-ra",
                "dara3", "dara3-masz"},
}

# Invert for fast lookup
_TERM_TO_CAT = {}
for cat, members in CAT_MEMBERS.items():
    for m in members:
        _TERM_TO_CAT[m] = cat


def animal_cat(term):
    """Return category for a raw animal term from animals_detail."""
    t = term.strip()
    # Direct match
    if t in _TERM_TO_CAT:
        return _TERM_TO_CAT[t]
    # Strip qualifiers like -niga, -saga, -ga for matching
    base_cleaned = re.sub(r'-(niga|saga|ga|gal|tur|babbar|babbar2|gi6|su-a|su-ga)$', '', t)
    if base_cleaned in _TERM_TO_CAT:
        return _TERM_TO_CAT[base_cleaned]
    # Try base (before first hyphen)
    base = t.split("-")[0] if "-" in t else t
    if base in _TERM_TO_CAT:
        return _TERM_TO_CAT[base]
    # Check if it contains a known animal base
    for member_term, c in _TERM_TO_CAT.items():
        if t.startswith(member_term):
            return c
    return "other"


def parse_animals(detail):
    """Yield (count, raw_term, category, is_niga) tuples."""
    for m in ANIMAL_RE.finditer(detail or ""):
        n = int(m.group(1) or m.group(2))
        raw = m.group(3).strip()
        is_niga = "niga" in raw.lower()
        yield n, raw, animal_cat(raw), is_niga


# ── Flow classification ──────────────────────────────────────────────────────

FLOW_MAP = {
    "delivery": "in", "royal_delivery": "in", "birth_record": "in",
    "expenditure": "out", "regular_offering": "out",
    "transfer": "internal", "receipt": "internal",
    "running_account": "internal", "deficit_account": "internal",
    "sub_disbursement": "internal",
}


def flow_of(tx):
    return FLOW_MAP.get(tx or "", "unknown")


# ── Bureau mapping ───────────────────────────────────────────────────────────

OFFICE_TO_BUREAU = {
    "Chief Official": "C",
    "Disbursal": "D", "Disbursal-NakabtumA": "D", "Disbursal-NakabtumB": "D",
    "Disbursal-NippurUr": "D", "Disbursal-RoyalCourt": "D",
    "Disbursal-Tummal": "D", "Disbursal-ExoticAnimals": "D",
    "Shepherds": "S", "Shepherds-LuNingirsu": "S", "Shepherds-Enlila": "S",
    "DeadAnimals-Kitchen": "X", "DeadAnimals-Hides": "X",
}


def bureau_of(row):
    for field in ("source_office", "receiver_office"):
        office = (row.get(field) or "").split(";")[0].strip()
        if office in OFFICE_TO_BUREAU:
            return OFFICE_TO_BUREAU[office]
    return "?"


# ── Helpers ──────────────────────────────────────────────────────────────────

def safe_int(val, default=0):
    """Safely parse an integer from CSV, handling NaN and empty strings."""
    if not val or val == "NaN" or val == "nan" or val == "":
        return default
    try:
        return int(float(val))
    except (ValueError, TypeError):
        return default


def safe_float(val, default=0.0):
    """Safely parse a float from CSV."""
    if not val or val == "NaN" or val == "nan" or val == "":
        return default
    try:
        return float(val)
    except (ValueError, TypeError):
        return default


# ── Load and process ─────────────────────────────────────────────────────────

def load_data(path=None):
    """Load CSV and return list of processed tablet records."""
    tablets = []
    with open(path or EXTRACTED, "r", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            ruler = norm_ruler((r.get("ruler") or "").strip())
            try:
                year = int(r.get("regnal_year") or 0)
            except ValueError:
                year = 0
            try:
                month = int(r.get("month_number") or 0)
            except ValueError:
                month = 0

            tx = (r.get("transaction_type") or "").strip()
            flow = flow_of(tx)
            bureau = bureau_of(r)

            # Parse animals (now with niga tracking)
            by_cat = Counter()
            niga_count = 0
            regular_count = 0
            for n, raw, c, is_niga in parse_animals(r.get("animals_detail") or ""):
                by_cat[c] += n
                if is_niga:
                    niga_count += n
                else:
                    regular_count += n

            total = safe_int(r.get("total_animals"))
            total_certain = safe_int(r.get("total_animals_certain"))
            total_uncertain = safe_int(r.get("total_animals_uncertain"))
            status = (r.get("total_animals_status") or "").strip()
            pres_score = safe_float(r.get("preservation_score"))

            # Divine recipients
            gods = []
            if r.get("divine_recipients"):
                for g in r["divine_recipients"].split("; "):
                    g = g.strip()
                    if g:
                        gods.append(g)

            tablets.append({
                "id": r.get("tablet_id", ""),
                "ruler": ruler,
                "year": year,
                "month": month,
                "abs_year": abs_year(ruler, year) if ruler and year > 0 else -1,
                "period": period_label(ruler, year) if ruler and year > 0 else "",
                "tx": tx,
                "flow": flow,
                "bureau": bureau,
                "by_cat": dict(by_cat),
                "total": total,
                "total_certain": total_certain,
                "total_uncertain": total_uncertain,
                "status": status,
                "pres_score": pres_score,
                "niga_count": niga_count,
                "regular_count": regular_count,
                "has_sum": r.get("has_summary_line") == "1",
                "has_sub": r.get("has_sza3_bi_ta") == "1",
                "gods": gods,
                "dest": (r.get("destination") or "").strip(),
                "dest_cat": (r.get("destination_category") or "").strip(),
                "source": (r.get("source") or "").strip(),
                "receiver": (r.get("receiver") or "").strip(),
                "source_norm": (r.get("source_normalized") or "").strip(),
                "receiver_norm": (r.get("receiver_normalized") or "").strip(),
                "has_translit": r.get("has_transliteration") == "1",
                "month_name": (r.get("month_name") or "").strip(),
            })
    return tablets


def compute_aggregations(tablets, input_path=None):
    """Compute all dashboard data from tablet records.
    Returns two versions: 'all' and 'filtered' (no szu-nigin, no sza3-bi-ta)."""

    results = {}
    for label, data in [("all", tablets),
                        ("filtered", [t for t in tablets
                                      if not t["has_sum"] and not t["has_sub"]])]:
        agg = {}

        # -- Corpus stats --
        dated = [t for t in data if t["ruler"] and t["year"] > 0]
        with_animals = [t for t in data if t["total"] > 0]
        total_certain = sum(t["total_certain"] for t in data)
        total_uncertain = sum(t["total_uncertain"] for t in data)
        certainty_denom = total_certain + total_uncertain
        certainty_rate = total_certain / certainty_denom if certainty_denom > 0 else 0

        status_complete = sum(1 for t in data if t["status"] == "complete")
        status_incomplete = sum(1 for t in data if t["status"] == "incomplete")

        pres_scores = [t["pres_score"] for t in data if t["pres_score"] > 0]
        mean_pres = statistics.mean(pres_scores) if pres_scores else 0
        median_pres = statistics.median(pres_scores) if pres_scores else 0
        pres_above_90 = sum(1 for p in pres_scores if p >= 0.9)
        pres_above_80 = sum(1 for p in pres_scores if p >= 0.8)

        no_translit = sum(1 for t in tablets if not t["has_translit"])

        agg["stats"] = {
            "total_tablets": len(data),
            "dated_tablets": len(dated),
            "with_animals": len(with_animals),
            "total_animals": sum(t["total"] for t in data),
            "with_gods": sum(1 for t in data if t["gods"]),
            "with_dest": sum(1 for t in data if t["dest"]),
            "has_sum_count": sum(1 for t in tablets if t["has_sum"]),
            "has_sub_count": sum(1 for t in tablets if t["has_sub"]),
            "total_certain": total_certain,
            "total_uncertain": total_uncertain,
            "certainty_rate": round(certainty_rate, 4),
            "status_complete": status_complete,
            "status_incomplete": status_incomplete,
            "mean_preservation": round(mean_pres, 4),
            "median_preservation": round(median_pres, 4),
            "pres_above_90": pres_above_90,
            "pres_above_80": pres_above_80,
            "no_translit": no_translit,
        }

        # -- Per year: tablets, animals by flow and category --
        year_data = defaultdict(lambda: {
            "tablets": 0, "animals": 0,
            "flow_in": 0, "flow_out": 0, "flow_internal": 0,
            "flow_ext_in": 0, "flow_ext_out": 0,
            "cats": Counter()
        })
        for t in dated:
            if t["abs_year"] < 0:
                continue
            yd = year_data[t["abs_year"]]
            yd["tablets"] += 1
            yd["animals"] += t["total"]
            if t["flow"] == "in":
                yd["flow_in"] += t["total"]
                yd["flow_ext_in"] += t["total"]
            elif t["flow"] == "out":
                yd["flow_out"] += t["total"]
                yd["flow_ext_out"] += t["total"]
            elif t["flow"] == "internal":
                yd["flow_internal"] += t["total"]
            for c, n in t["by_cat"].items():
                yd["cats"][c] += n

        # Convert to sorted list
        agg["yearly"] = []
        for ay in sorted(year_data.keys()):
            yd = year_data[ay]
            ruler_name, ry = "", 0
            off = 0
            for rn, _, ln in RULER_ORDER:
                if off < ay <= off + ln:
                    ruler_name = rn
                    ry = ay - off
                    break
                off += ln
            agg["yearly"].append({
                "abs_year": ay,
                "label": f"{ABBR.get(ruler_name, '?')}.{ry:02d}",
                "ruler": ruler_name,
                "year": ry,
                "tablets": yd["tablets"],
                "animals": yd["animals"],
                "flow_in": yd["flow_in"],
                "flow_out": yd["flow_out"],
                "flow_internal": yd["flow_internal"],
                "flow_ext_in": yd["flow_ext_in"],
                "flow_ext_out": yd["flow_ext_out"],
                "cats": dict(yd["cats"]),
            })

        # -- Monthly distribution --
        month_data = defaultdict(lambda: {"tablets": 0, "animals": 0, "cats": Counter()})
        for t in dated:
            if 1 <= t["month"] <= 13:
                md = month_data[t["month"]]
                md["tablets"] += 1
                md["animals"] += t["total"]
                for c, n in t["by_cat"].items():
                    md["cats"][c] += n
        agg["monthly"] = []
        for m in range(1, 14):
            md = month_data[m]
            agg["monthly"].append({
                "month": m,
                "tablets": md["tablets"],
                "animals": md["animals"],
                "cats": dict(md["cats"]),
            })

        # -- Month x year heatmap data (tablet count) --
        heatmap = defaultdict(int)
        heatmap_animals = defaultdict(int)
        for t in dated:
            if 1 <= t["month"] <= 12 and t["abs_year"] > 0:
                heatmap[(t["month"], t["abs_year"])] += 1
                heatmap_animals[(t["month"], t["abs_year"])] += t["total"]
        agg["heatmap"] = [{"m": k[0], "y": k[1], "n": v}
                          for k, v in sorted(heatmap.items())]
        agg["heatmap_animals"] = [{"m": k[0], "y": k[1], "n": v}
                                  for k, v in sorted(heatmap_animals.items())]

        # -- Divine recipients --
        god_counter = Counter()
        god_animals = Counter()
        god_by_year = defaultdict(Counter)
        god_by_month = defaultdict(Counter)
        god_by_animal = defaultdict(Counter)
        god_niga = Counter()
        god_regular = Counter()
        for t in data:
            for g in t["gods"]:
                god_counter[g] += 1
                god_animals[g] += t["total"]
                god_niga[g] += t["niga_count"]
                god_regular[g] += t["regular_count"]
                if t["abs_year"] > 0:
                    god_by_year[g][t["abs_year"]] += 1
                if 1 <= t["month"] <= 12:
                    god_by_month[g][t["month"]] += 1
                for c, n in t["by_cat"].items():
                    god_by_animal[g][c] += n

        top_gods = god_counter.most_common(30)
        agg["deities"] = []
        for g, count in top_gods:
            agg["deities"].append({
                "name": g,
                "count": count,
                "animals": god_animals[g],
                "by_year": dict(god_by_year[g]),
                "by_month": dict(god_by_month[g]),
                "by_animal": dict(god_by_animal[g]),
                "niga_count": god_niga[g],
                "regular_count": god_regular[g],
            })

        # -- Global niga per category --
        niga_by_cat = Counter()
        regular_by_cat = Counter()
        for t in data:
            for n, raw, c, is_niga in parse_animals(
                    ";".join(f"{v}x{k}" for k, v in t["by_cat"].items())
                    if False else ""):
                pass
        # Recompute from raw detail more efficiently: just sum from tablets
        cat_niga = Counter()
        cat_regular = Counter()
        for t in data:
            # We already have niga/regular counts but not per-cat
            # Use a simple approach: iterate parse once
            pass
        # Actually, let's re-parse animals_detail for niga per cat
        # We'll do this from the raw CSV data in a second pass
        agg["global_niga_by_cat"] = {}  # will be filled below

        # -- Bureau analysis --
        bureau_counter = Counter()
        bureau_animals = Counter()
        bureau_by_year = defaultdict(Counter)
        bureau_by_cat = defaultdict(Counter)
        for t in data:
            b = t["bureau"]
            bureau_counter[b] += 1
            bureau_animals[b] += t["total"]
            if t["abs_year"] > 0:
                bureau_by_year[b][t["abs_year"]] += t["total"]
            for c, n in t["by_cat"].items():
                bureau_by_cat[b][c] += n
        agg["bureaus"] = []
        for b in ["C", "D", "S", "X", "?"]:
            if bureau_counter[b] > 0:
                agg["bureaus"].append({
                    "code": b,
                    "tablets": bureau_counter[b],
                    "animals": bureau_animals[b],
                    "by_year": dict(bureau_by_year[b]),
                    "by_cat": dict(bureau_by_cat[b]),
                })

        # -- Top officials (source) --
        src_counter = Counter()
        src_animals = Counter()
        src_by_year = defaultdict(Counter)
        for t in data:
            if t["source"]:
                src_counter[t["source"]] += 1
                src_animals[t["source"]] += t["total"]
                if t["abs_year"] > 0:
                    src_by_year[t["source"]][t["abs_year"]] += 1
        agg["officials_source"] = []
        for name, count in src_counter.most_common(25):
            agg["officials_source"].append({
                "name": name,
                "norm": "",
                "count": count,
                "animals": src_animals[name],
                "by_year": dict(src_by_year[name]),
            })

        # -- Top officials (receiver) --
        rcv_counter = Counter()
        rcv_animals = Counter()
        rcv_by_year = defaultdict(Counter)
        for t in data:
            if t["receiver"]:
                rcv_counter[t["receiver"]] += 1
                rcv_animals[t["receiver"]] += t["total"]
                if t["abs_year"] > 0:
                    rcv_by_year[t["receiver"]][t["abs_year"]] += 1
        agg["officials_receiver"] = []
        for name, count in rcv_counter.most_common(25):
            agg["officials_receiver"].append({
                "name": name,
                "count": count,
                "animals": rcv_animals[name],
                "by_year": dict(rcv_by_year[name]),
            })

        # -- Official timeline data (combined source + receiver) --
        official_combined = Counter()
        official_years = defaultdict(Counter)  # name -> {abs_year: count}
        official_bureau = {}
        for t in data:
            for person in [t["source"], t["receiver"]]:
                if person:
                    official_combined[person] += 1
                    if t["abs_year"] > 0:
                        official_years[person][t["abs_year"]] += 1
                    if person not in official_bureau:
                        official_bureau[person] = t["bureau"]
        agg["official_timeline"] = []
        for name, count in official_combined.most_common(20):
            years_dict = official_years[name]
            if years_dict:
                first_y = min(years_dict.keys())
                last_y = max(years_dict.keys())
            else:
                first_y = 0
                last_y = 0
            agg["official_timeline"].append({
                "name": name,
                "count": count,
                "bureau": official_bureau.get(name, "?"),
                "first_year": first_y,
                "last_year": last_y,
                "by_year": dict(years_dict),
            })

        # -- Destinations --
        dest_counter = Counter()
        dest_animals = Counter()
        for t in data:
            if t["dest"]:
                dest_counter[t["dest"]] += 1
                dest_animals[t["dest"]] += t["total"]
        agg["destinations"] = []
        for name, count in dest_counter.most_common(20):
            agg["destinations"].append({
                "name": name,
                "count": count,
                "animals": dest_animals[name],
            })

        # -- Transaction types --
        tx_counter = Counter()
        tx_animals = Counter()
        for t in data:
            if t["tx"]:
                tx_counter[t["tx"]] += 1
                tx_animals[t["tx"]] += t["total"]
        agg["tx_types"] = []
        for name, count in tx_counter.most_common():
            agg["tx_types"].append({
                "name": name,
                "flow": flow_of(name),
                "count": count,
                "animals": tx_animals[name],
            })

        # -- Animal composition per ruler --
        ruler_cats = defaultdict(Counter)
        ruler_total = Counter()
        for t in data:
            if t["ruler"]:
                for c, n in t["by_cat"].items():
                    ruler_cats[t["ruler"]][c] += n
                ruler_total[t["ruler"]] += t["total"]
        agg["ruler_composition"] = []
        for rn, _, _ in RULER_ORDER:
            if ruler_total[rn] > 0:
                agg["ruler_composition"].append({
                    "ruler": rn,
                    "abbr": ABBR[rn],
                    "total": ruler_total[rn],
                    "cats": dict(ruler_cats[rn]),
                })

        # -- Deity x month heatmap for top 12 gods --
        agg["deity_month_heatmap"] = []
        for g, _ in top_gods[:12]:
            row = {"name": g, "months": dict(god_by_month[g])}
            agg["deity_month_heatmap"].append(row)

        # -- Sensitivity data: key findings for comparison --
        monthly_animals = agg["monthly"][:12]
        if monthly_animals:
            peak_idx = max(range(12), key=lambda i: monthly_animals[i]["animals"])
            trough_idx = min(range(12), key=lambda i: monthly_animals[i]["animals"] if monthly_animals[i]["animals"] > 0 else float('inf'))
            peak_val = monthly_animals[peak_idx]["animals"]
            trough_val = monthly_animals[trough_idx]["animals"] if monthly_animals[trough_idx]["animals"] > 0 else 1
            pt_ratio = round(peak_val / trough_val, 1)
        else:
            peak_idx, trough_idx, pt_ratio = 0, 0, 0

        top3_deities = [d["name"] for d in agg["deities"][:3]]

        agg["sensitivity"] = {
            "monthly_peak": peak_idx + 1,
            "monthly_trough": trough_idx + 1,
            "peak_trough_ratio": pt_ratio,
            "top3_deities": top3_deities,
        }

        results[label] = agg

    # -- Compute global niga by category (from raw tablet data) --
    cat_niga = Counter()
    cat_total = Counter()
    for t in tablets:
        for c, n in t["by_cat"].items():
            cat_total[c] += n
        cat_niga["_total_niga"] += t["niga_count"]
        cat_niga["_total_regular"] += t["regular_count"]
    # We need per-cat niga, so re-parse from the original data
    # Actually do a second pass over tablets with the raw detail
    # This is cleaner: just re-read the CSV for the niga per cat breakdown
    niga_per_cat = Counter()
    regular_per_cat = Counter()
    with open(input_path or EXTRACTED, "r", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            for n, raw, c, is_niga in parse_animals(r.get("animals_detail") or ""):
                if is_niga:
                    niga_per_cat[c] += n
                else:
                    regular_per_cat[c] += n
    global_niga_by_cat = {}
    for c in set(list(niga_per_cat.keys()) + list(regular_per_cat.keys())):
        total = niga_per_cat[c] + regular_per_cat[c]
        pct = round(niga_per_cat[c] / total * 100, 1) if total > 0 else 0
        global_niga_by_cat[c] = {
            "niga": niga_per_cat[c],
            "regular": regular_per_cat[c],
            "pct_niga": pct,
        }
    for mode_label in ["all", "filtered"]:
        results[mode_label]["global_niga_by_cat"] = global_niga_by_cat

    # -- Concentration risk stats --
    for mode_label in ["all", "filtered"]:
        all_totals = sorted([t["total"] for t in (tablets if mode_label == "all"
                            else [t for t in tablets if not t["has_sum"] and not t["has_sub"]])],
                           reverse=True)
        total_sum = sum(all_totals)
        top20_sum = sum(all_totals[:20])
        results[mode_label]["concentration"] = {
            "top20_animals": top20_sum,
            "total_animals": total_sum,
            "top20_pct": round(top20_sum / total_sum * 100, 0) if total_sum > 0 else 0,
        }

    return results


# ── Reign boundaries for JS ─────────────────────────────────────────────────

def compute_reign_boundaries():
    """Compute absolute-year start/end for each ruler."""
    boundaries = []
    off = 0
    for name, abbr, length in RULER_ORDER:
        boundaries.append({
            "ruler": name,
            "abbr": abbr,
            "start": off + 1,
            "end": off + length,
        })
        off += length
    return boundaries


# ── Methodology constants ────────────────────────────────────────────────────

GROUND_TRUTH_COUNT = 24
GROUND_TRUTH_ACCURACY = "92%"


# ── Generate HTML ────────────────────────────────────────────────────────────

def generate_html(agg_data):
    """Return the complete HTML string for the dashboard."""

    data_json = json.dumps(agg_data, ensure_ascii=False)

    ruler_order_json = json.dumps([
        {"name": n, "abbr": a, "length": ln}
        for n, a, ln in RULER_ORDER
    ])

    reign_boundaries_json = json.dumps(compute_reign_boundaries())

    # Methodology stats (hardcoded values that come from validation)
    method_json = json.dumps({
        "ground_truth_count": GROUND_TRUTH_COUNT,
        "ground_truth_accuracy": GROUND_TRUTH_ACCURACY,
    })

    html = f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Puzris-Dagan Corpus Dashboard</title>
<script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.7/dist/chart.umd.min.js"></script>
<script src="https://cdn.jsdelivr.net/npm/chartjs-plugin-annotation@3.0.1/dist/chartjs-plugin-annotation.min.js"></script>
<style>
:root {{
  --bg: #0a0e1a;
  --surface: #111827;
  --surface2: #1a2235;
  --border: rgba(60,70,110,0.35);
  --text: #e4e8f4;
  --text-dim: #6878a0;
  --accent: #4a9eff;
  --gold: #d4a853;
  --green: #00d68f;
  --red: #ff6b6b;
  --orange: #ff9f43;
}}
* {{ margin:0; padding:0; box-sizing:border-box; }}
body {{
  font-family: 'Inter', -apple-system, system-ui, sans-serif;
  background: var(--bg);
  color: var(--text);
  line-height: 1.5;
}}
.header {{
  background: var(--surface);
  border-bottom: 1px solid var(--border);
  padding: 20px 32px;
  position: sticky;
  top: 0;
  z-index: 100;
}}
.header h1 {{
  font-size: 22px;
  font-weight: 700;
  margin-bottom: 4px;
}}
.header .subtitle {{
  color: var(--text-dim);
  font-size: 13px;
}}
.filters {{
  display: flex;
  gap: 16px;
  align-items: center;
  margin-top: 12px;
  flex-wrap: wrap;
}}
.filter-group {{
  display: flex;
  align-items: center;
  gap: 6px;
  font-size: 13px;
}}
.filter-group label {{
  color: var(--text-dim);
  font-weight: 500;
}}
.filter-group select {{
  background: var(--surface2);
  color: var(--text);
  border: 1px solid var(--border);
  border-radius: 6px;
  padding: 4px 8px;
  font-size: 12px;
  cursor: pointer;
}}
.toggle {{
  position: relative;
  width: 36px;
  height: 20px;
  cursor: pointer;
}}
.toggle input {{ opacity: 0; width: 0; height: 0; }}
.toggle .slider {{
  position: absolute;
  inset: 0;
  background: #374151;
  border-radius: 10px;
  transition: .2s;
}}
.toggle .slider:before {{
  content: '';
  position: absolute;
  width: 16px; height: 16px;
  left: 2px; bottom: 2px;
  background: white;
  border-radius: 50%;
  transition: .2s;
}}
.toggle input:checked + .slider {{ background: var(--accent); }}
.toggle input:checked + .slider:before {{ transform: translateX(16px); }}
.stat-row {{
  display: flex;
  gap: 12px;
  margin-top: 12px;
  flex-wrap: wrap;
}}
.stat-card {{
  background: var(--surface2);
  border: 1px solid var(--border);
  border-radius: 8px;
  padding: 10px 16px;
  min-width: 140px;
}}
.stat-card .value {{
  font-size: 20px;
  font-weight: 700;
  color: var(--accent);
}}
.stat-card .label {{
  font-size: 11px;
  color: var(--text-dim);
  text-transform: uppercase;
  letter-spacing: 0.5px;
}}
.container {{
  max-width: 1400px;
  margin: 0 auto;
  padding: 24px 32px;
}}
.section {{
  margin-bottom: 40px;
}}
.section-title {{
  font-size: 18px;
  font-weight: 700;
  margin-bottom: 16px;
  padding-bottom: 8px;
  border-bottom: 1px solid var(--border);
  display: flex;
  align-items: center;
  gap: 8px;
}}
.section-title .num {{
  background: var(--accent);
  color: white;
  width: 28px; height: 28px;
  border-radius: 50%;
  display: flex;
  align-items: center;
  justify-content: center;
  font-size: 14px;
  font-weight: 700;
}}
.chart-row {{
  display: grid;
  grid-template-columns: 1fr 1fr;
  gap: 20px;
}}
.chart-row.full {{
  grid-template-columns: 1fr;
}}
.chart-row.triple {{
  grid-template-columns: 1fr 1fr 1fr;
}}
.chart-card {{
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: 12px;
  padding: 20px;
}}
.chart-card h3 {{
  font-size: 14px;
  font-weight: 600;
  margin-bottom: 4px;
}}
.chart-card .desc {{
  font-size: 12px;
  color: var(--text-dim);
  margin-bottom: 12px;
}}
.chart-wrap {{
  position: relative;
  height: 300px;
}}
.chart-wrap.tall {{
  height: 450px;
}}
.chart-wrap.short {{
  height: 220px;
}}
.insight {{
  margin-top: 10px;
  padding: 10px 14px;
  background: rgba(74,158,255,0.08);
  border-left: 3px solid var(--accent);
  border-radius: 0 8px 8px 0;
  font-size: 12px;
  color: var(--text);
}}
.insight strong {{ color: var(--accent); }}
table.data-table {{
  width: 100%;
  border-collapse: collapse;
  font-size: 13px;
  margin-top: 8px;
}}
table.data-table th {{
  text-align: left;
  padding: 8px 12px;
  border-bottom: 2px solid var(--border);
  color: var(--text-dim);
  font-weight: 600;
  font-size: 11px;
  text-transform: uppercase;
}}
table.data-table td {{
  padding: 6px 12px;
  border-bottom: 1px solid rgba(60,70,110,0.2);
}}
table.data-table tr:hover {{ background: rgba(74,158,255,0.05); }}
.bar-inline {{
  display: inline-block;
  height: 8px;
  border-radius: 4px;
  background: var(--accent);
  margin-right: 8px;
  vertical-align: middle;
}}
/* Heatmap styles */
.heatmap-container {{
  position: relative;
  width: 100%;
  overflow-x: auto;
}}
.heatmap-tooltip {{
  position: fixed;
  background: var(--surface2);
  border: 1px solid var(--border);
  border-radius: 6px;
  padding: 6px 10px;
  font-size: 12px;
  pointer-events: none;
  z-index: 200;
  display: none;
  white-space: nowrap;
}}
.heatmap-controls {{
  display: flex;
  gap: 12px;
  align-items: center;
  margin-bottom: 10px;
  font-size: 12px;
}}
.heatmap-controls select {{
  background: var(--surface2);
  color: var(--text);
  border: 1px solid var(--border);
  border-radius: 6px;
  padding: 4px 8px;
  font-size: 12px;
}}
.legend-strip {{
  display: flex;
  align-items: center;
  gap: 4px;
  margin-top: 8px;
  font-size: 11px;
  color: var(--text-dim);
}}
.legend-strip .gradient {{
  width: 200px;
  height: 12px;
  border-radius: 3px;
}}
/* Methodology section styling */
.method-section {{
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: 12px;
  padding: 24px;
  margin-bottom: 20px;
}}
.method-section h4 {{
  font-size: 14px;
  font-weight: 600;
  margin-bottom: 12px;
  color: var(--text);
}}
.method-grid {{
  display: grid;
  grid-template-columns: 1fr 1fr;
  gap: 20px;
}}
.method-stat {{
  display: flex;
  justify-content: space-between;
  padding: 6px 0;
  border-bottom: 1px solid rgba(60,70,110,0.15);
  font-size: 13px;
}}
.method-stat .ms-label {{ color: var(--text-dim); }}
.method-stat .ms-value {{ font-weight: 600; color: var(--text); }}
.sensitivity-panel {{
  display: grid;
  grid-template-columns: 1fr 1fr;
  gap: 20px;
  margin-top: 12px;
}}
.sensitivity-col {{
  background: var(--surface2);
  border: 1px solid var(--border);
  border-radius: 8px;
  padding: 16px;
}}
.sensitivity-col h5 {{
  font-size: 13px;
  font-weight: 600;
  margin-bottom: 10px;
  padding-bottom: 6px;
  border-bottom: 1px solid var(--border);
}}
.sensitivity-col .s-row {{
  display: flex;
  justify-content: space-between;
  padding: 4px 0;
  font-size: 12px;
}}
.sensitivity-col .s-row .s-label {{ color: var(--text-dim); }}
.note-box {{
  background: rgba(212,168,83,0.08);
  border-left: 3px solid var(--gold);
  border-radius: 0 8px 8px 0;
  padding: 12px 16px;
  margin-top: 16px;
  font-size: 12px;
}}
.note-box strong {{ color: var(--gold); }}
@media (max-width: 900px) {{
  .chart-row {{ grid-template-columns: 1fr; }}
  .chart-row.triple {{ grid-template-columns: 1fr; }}
  .method-grid {{ grid-template-columns: 1fr; }}
  .sensitivity-panel {{ grid-template-columns: 1fr; }}
}}
</style>
</head>
<body>

<div class="heatmap-tooltip" id="hm-tooltip"></div>

<div class="header">
  <h1>Puzris-Dagan Corpus Explorer</h1>
  <div class="subtitle">Interactive analysis dashboard for the Ur III livestock archive</div>
  <div class="filters">
    <div class="filter-group">
      <label>Exclude su-nigin tablets:</label>
      <label class="toggle">
        <input type="checkbox" id="filter-sum" checked>
        <span class="slider"></span>
      </label>
    </div>
    <div class="filter-group">
      <label>Exclude sa3-bi-ta tablets:</label>
      <label class="toggle">
        <input type="checkbox" id="filter-sub" checked>
        <span class="slider"></span>
      </label>
    </div>
    <div class="filter-group">
      <label>Flow view:</label>
      <select id="flow-filter">
        <option value="all">All flows</option>
        <option value="external">External only (in+out)</option>
        <option value="internal">Internal only</option>
      </select>
    </div>
    <div class="filter-group" style="margin-left:auto;">
      <span style="font-size:12px;color:var(--text-dim);" id="filter-status">Filtered: excludes summary/sub-disbursement tablets</span>
    </div>
  </div>
  <div class="stat-row" id="stats-row"></div>
</div>

<div class="container">

  <!-- Section 1: Timeline -->
  <div class="section">
    <div class="section-title"><span class="num">1</span> Archive Timeline</div>
    <div class="chart-row full">
      <div class="chart-card">
        <h3>Tablets per regnal year</h3>
        <div class="desc">Administrative activity across the archive's lifespan (ca. 2056-2026 BCE)</div>
        <div class="chart-wrap"><canvas id="chart-yearly-tablets"></canvas></div>
      </div>
    </div>
    <div class="chart-row" style="margin-top:20px">
      <div class="chart-card">
        <h3>Animals per year (by flow)</h3>
        <div class="desc">External flows (in + out) vs. internal bookkeeping</div>
        <div class="chart-wrap tall"><canvas id="chart-yearly-flow"></canvas></div>
      </div>
      <div class="chart-card">
        <h3>Animals per year (by category)</h3>
        <div class="desc">Species composition changes across the archive period</div>
        <div class="chart-wrap tall"><canvas id="chart-yearly-cats"></canvas></div>
      </div>
    </div>
  </div>

  <!-- Section 2: Seasonal Patterns -->
  <div class="section">
    <div class="section-title"><span class="num">2</span> Seasonal Patterns (cf. Sallaberger 1993)</div>
    <div class="chart-row">
      <div class="chart-card">
        <h3>Monthly tablet distribution</h3>
        <div class="desc">Number of tablets per month across entire corpus</div>
        <div class="chart-wrap"><canvas id="chart-monthly-tablets"></canvas></div>
      </div>
      <div class="chart-card">
        <h3>Monthly animal totals</h3>
        <div class="desc">Total animals recorded per month</div>
        <div class="chart-wrap"><canvas id="chart-monthly-animals"></canvas></div>
      </div>
    </div>
    <div class="chart-row full" style="margin-top:20px;">
      <div class="chart-card">
        <h3>Monthly animals by category</h3>
        <div class="desc">Do different animal types show different seasonal patterns? (cf. Widell 2020 on breeding seasons)</div>
        <div class="chart-wrap tall"><canvas id="chart-monthly-cats"></canvas></div>
      </div>
    </div>
  </div>

  <!-- Section 3: Month x Year Heatmap -->
  <div class="section">
    <div class="section-title"><span class="num">3</span> Month x Year Heatmap</div>
    <div class="chart-row full">
      <div class="chart-card">
        <h3>Administrative density across the archive</h3>
        <div class="desc">Each cell shows the count for a specific month in a specific year. Reveals gaps, seasonal pulses, and regime transitions.</div>
        <div class="heatmap-controls">
          <label>Metric:</label>
          <select id="heatmap-metric">
            <option value="tablets">Tablets</option>
            <option value="animals">Animals</option>
          </select>
        </div>
        <div class="heatmap-container">
          <canvas id="heatmap-canvas"></canvas>
        </div>
        <div class="legend-strip" id="heatmap-legend"></div>
      </div>
    </div>
  </div>

  <!-- Section 4: Animal Composition -->
  <div class="section">
    <div class="section-title"><span class="num">4</span> Animal Composition (cf. Steinkeller 1995)</div>
    <div class="chart-row">
      <div class="chart-card">
        <h3>Overall species breakdown</h3>
        <div class="desc">Proportion of each animal category in the entire corpus</div>
        <div class="chart-wrap"><canvas id="chart-species-pie"></canvas></div>
      </div>
      <div class="chart-card">
        <h3>Composition per ruler</h3>
        <div class="desc">Does the animal mix change between reigns?</div>
        <div class="chart-wrap"><canvas id="chart-ruler-comp"></canvas></div>
      </div>
    </div>
  </div>

  <!-- Section 5: Divine Recipients -->
  <div class="section">
    <div class="section-title"><span class="num">5</span> Divine Recipients &amp; Cult Offerings</div>
    <div class="chart-row">
      <div class="chart-card">
        <h3>Top 20 deities by attestation frequency</h3>
        <div class="desc">How many tablets name each deity as recipient</div>
        <div class="chart-wrap tall"><canvas id="chart-deities-rank"></canvas></div>
      </div>
      <div class="chart-card">
        <h3>Top deities: animal composition</h3>
        <div class="desc">Which animal types are offered to which gods?</div>
        <div class="chart-wrap tall"><canvas id="chart-deity-animals"></canvas></div>
      </div>
    </div>
    <div class="chart-row full" style="margin-top:20px;">
      <div class="chart-card">
        <h3>Deity offerings: monthly pattern (top 12)</h3>
        <div class="desc">Seasonal distribution of offerings per deity</div>
        <div class="chart-wrap tall" style="height:500px"><canvas id="chart-deity-months"></canvas></div>
      </div>
    </div>
  </div>

  <!-- Section 5b: Niga (Offering Quality) -->
  <div class="section">
    <div class="section-title"><span class="num">5b</span> Niga (Fattened) Offering Quality</div>
    <div class="chart-row">
      <div class="chart-card">
        <h3>Top 15 deities: fattened (niga) vs. regular offerings</h3>
        <div class="desc">Percentage of niga-qualified animals per deity. Niga animals were specially fattened for high-status offerings.</div>
        <div class="chart-wrap tall"><canvas id="chart-niga-deities"></canvas></div>
        <div class="insight">
          The proportion of fattened offerings varies considerably across deities.
          Deities connected to the royal ancestral cult tend to receive a higher share of <strong>niga</strong> animals,
          suggesting preferential treatment in offering quality.
        </div>
      </div>
      <div class="chart-card">
        <h3>Niga percentage by animal category</h3>
        <div class="desc">Which species are most often fattened?</div>
        <div class="chart-wrap tall"><canvas id="chart-niga-cats"></canvas></div>
      </div>
    </div>
  </div>

  <!-- Section 6: Bureau Analysis -->
  <div class="section">
    <div class="section-title"><span class="num">6</span> Bureau Analysis (cf. Tsouparopoulou 2013)</div>
    <div class="chart-row">
      <div class="chart-card">
        <h3>Tablets per bureau</h3>
        <div class="desc">C = Chief Official, D = Disbursal, S = Shepherds, X = Dead Animals, ? = Unassigned</div>
        <div class="chart-wrap"><canvas id="chart-bureau-tablets"></canvas></div>
      </div>
      <div class="chart-card">
        <h3>Animals per bureau</h3>
        <div class="desc">Total animals flowing through each bureau</div>
        <div class="chart-wrap"><canvas id="chart-bureau-animals"></canvas></div>
      </div>
    </div>
    <div class="chart-row full" style="margin-top:20px;">
      <div class="chart-card">
        <h3>Bureau animal composition</h3>
        <div class="desc">What animal types does each bureau handle? Validates bureau specialisation.</div>
        <div class="chart-wrap tall"><canvas id="chart-bureau-comp"></canvas></div>
      </div>
    </div>
  </div>

  <!-- Section 7: Officials -->
  <div class="section">
    <div class="section-title"><span class="num">7</span> Key Officials (cf. Sigrist 1992, Liu 2019)</div>
    <div class="chart-row">
      <div class="chart-card">
        <h3>Top 15 sources (ki PN-ta)</h3>
        <div class="desc">Officials who most frequently appear as the originator/source of transactions</div>
        <div class="chart-wrap tall"><canvas id="chart-officials-src"></canvas></div>
      </div>
      <div class="chart-card">
        <h3>Top 15 receivers (PN i3-dab5 / su ba-ti)</h3>
        <div class="desc">Officials who most frequently receive animals</div>
        <div class="chart-wrap tall"><canvas id="chart-officials-rcv"></canvas></div>
      </div>
    </div>
  </div>

  <!-- Section 7b: Official Timeline -->
  <div class="section">
    <div class="section-title"><span class="num">7b</span> Official Active Periods</div>
    <div class="chart-row full">
      <div class="chart-card">
        <h3>Top 15 officials: Gantt-style timeline</h3>
        <div class="desc">Active period from first to last attestation. Bar color indicates bureau assignment (C=blue, D=green, S=orange, X=red, ?=grey).</div>
        <div class="chart-wrap tall" style="height:500px"><canvas id="chart-official-timeline"></canvas></div>
      </div>
    </div>
  </div>

  <!-- Section 8: Transaction Types -->
  <div class="section">
    <div class="section-title"><span class="num">8</span> Transaction Types</div>
    <div class="chart-row">
      <div class="chart-card">
        <h3>Transaction type distribution</h3>
        <div class="desc">Administrative classification of all dated tablets</div>
        <div class="chart-wrap"><canvas id="chart-tx-types"></canvas></div>
      </div>
      <div class="chart-card">
        <h3>Destinations</h3>
        <div class="desc">Top 15 named destinations for animals</div>
        <div class="chart-wrap"><canvas id="chart-destinations"></canvas></div>
      </div>
    </div>
  </div>

  <!-- Section 9: Methodology & Validation -->
  <div class="section" id="section-methodology">
    <div class="section-title"><span class="num">9</span> Methodology &amp; Validation</div>

    <div class="method-section">
      <h4>Corpus Statistics</h4>
      <div class="method-grid" id="method-corpus-grid"></div>
    </div>

    <div class="method-section">
      <h4>Sensitivity Check: All Tablets vs. Filtered Tablets</h4>
      <div class="desc" style="margin-bottom:12px;font-size:12px;color:var(--text-dim);">
        Comparing key findings across both modes demonstrates robustness of results to the exclusion of
        su-nigin (summary) and sa3-bi-ta (sub-disbursement) tablets.
      </div>
      <div class="sensitivity-panel" id="sensitivity-panel"></div>
    </div>

    <div class="method-section">
      <h4>Concentration Risk</h4>
      <div id="concentration-info"></div>
    </div>

    <div class="note-box">
      <strong>What we do not count:</strong><br>
      <span id="exclusion-notes"></span>
    </div>
  </div>

</div>

<script>
// ── Data ──
const DATA = {data_json};
const RULERS = {ruler_order_json};
const REIGN_BOUNDS = {reign_boundaries_json};
const METHOD = {method_json};

// ── Sumerian month names (for tooltips) ──
const SUMERIAN_MONTHS = {{
  1: 'mas-da-gu7', 2: 'ses-da-gu7', 3: 'u5-bi2-gu7',
  4: 'ki-siki-{{d}}nin-a-zu', 5: 'ezen-{{d}}nin-a-zu',
  6: 'a2-ki-ti', 7: 'ezen-{{d}}sul-gi', 8: 'su-esz5-sa',
  9: 'ezen-mah', 10: 'ezen-an-na', 11: 'ezen-me-ki-gal2',
  12: 'se-kin-ku5'
}};

// ── Palette ──
const CAT_COLORS = {{
  sheep: '#009E73', lamb: '#7FCEB6', goat: '#0072B2', cattle: '#CC79A7',
  calf: '#E5BCD2', equid: '#E69F00', gazelle: '#56B4E9', bird: '#D55E00',
  wild: '#F0E442', other: '#999999'
}};
const CAT_LABELS = {{
  sheep: 'Sheep', lamb: 'Lambs', goat: 'Goats', cattle: 'Cattle',
  calf: 'Calves', equid: 'Equids', gazelle: 'Gazelles', bird: 'Birds',
  wild: 'Wild animals', other: 'Other'
}};
const CAT_ORDER = ['sheep','lamb','goat','cattle','calf','equid','gazelle','bird','wild','other'];
const BUREAU_LABELS = {{
  C: 'Chief Official (C)', D: 'Disbursal (D)',
  S: 'Shepherds (S)', X: 'Dead Animals (X)', '?': 'Unknown'
}};
const BUREAU_COLORS = {{ C: '#4a9eff', D: '#00d68f', S: '#ff9f43', X: '#ff6b6b', '?': '#666' }};

// ── Chart defaults ──
Chart.defaults.color = '#8898b0';
Chart.defaults.borderColor = 'rgba(60,70,110,0.25)';
Chart.defaults.font.family = "'Inter', sans-serif";
Chart.defaults.font.size = 11;
Chart.defaults.plugins.legend.labels.usePointStyle = true;
Chart.defaults.plugins.legend.labels.pointStyle = 'circle';

// ── State ──
let currentData = 'filtered';
let flowMode = 'all';
const charts = {{}};

function getAgg() {{ return DATA[currentData]; }}

function fmt(n) {{ return n.toLocaleString('en-US'); }}

// ── Reign boundary annotation config ──
function reignAnnotations(yearlyData) {{
  const annots = {{}};
  if (!yearlyData || yearlyData.length === 0) return annots;
  const labels = yearlyData.map(y => y.label);
  // Find boundary indices where ruler changes
  let prevRuler = '';
  yearlyData.forEach((y, i) => {{
    if (y.ruler !== prevRuler && prevRuler !== '') {{
      annots['reign_' + i] = {{
        type: 'line',
        xMin: i - 0.5,
        xMax: i - 0.5,
        borderColor: 'rgba(255,255,255,0.2)',
        borderWidth: 1,
        borderDash: [4, 4],
        label: {{
          display: true,
          content: y.label.split('.')[0],
          position: 'start',
          color: 'rgba(255,255,255,0.5)',
          font: {{ size: 10, weight: 'bold' }},
          backgroundColor: 'transparent',
        }}
      }};
    }}
    prevRuler = y.ruler;
  }});
  return annots;
}}

// ── Stats row ──
function updateStats() {{
  const s = getAgg().stats;
  document.getElementById('stats-row').innerHTML = [
    ['Tablets', s.total_tablets, '--accent'],
    ['Dated', s.dated_tablets, '--accent'],
    ['With Animals', s.with_animals, '--green'],
    ['Total Animals', s.total_animals, '--gold'],
    ['With Deities', s.with_gods, '--orange'],
    ['su-nigin', s.has_sum_count, '--text-dim'],
    ['sa3-bi-ta', s.has_sub_count, '--text-dim'],
  ].map(([label, val, col]) =>
    `<div class="stat-card"><div class="value" style="color:var(${{col}})">${{fmt(val)}}</div><div class="label">${{label}}</div></div>`
  ).join('');
}}

// ── Chart builders ──

function yearlyTablets() {{
  const d = getAgg().yearly;
  const labels = d.map(y => y.label);
  const values = d.map(y => y.tablets);
  const colors = d.map(y => {{
    const r = y.ruler;
    return r === 'Šulgi' ? '#4a9eff' : r === 'Amar-Suen' ? '#00d68f' :
           r === 'Šū-Suen' ? '#ff9f43' : '#ff6b6b';
  }});
  if (charts.yt) charts.yt.destroy();
  charts.yt = new Chart(document.getElementById('chart-yearly-tablets'), {{
    type: 'bar',
    data: {{ labels, datasets: [{{ data: values, backgroundColor: colors, borderWidth: 0 }}] }},
    options: {{
      responsive: true, maintainAspectRatio: false,
      plugins: {{
        legend: {{ display: false }},
        tooltip: {{ callbacks: {{ title: (items) => items[0].label, label: (item) => fmt(item.raw) + ' tablets' }} }},
        annotation: {{ annotations: reignAnnotations(d) }}
      }},
      scales: {{
        x: {{ ticks: {{ maxRotation: 60, autoSkip: true, maxTicksLimit: 30, font: {{ size: 10 }} }} }},
        y: {{ beginAtZero: true, title: {{ display: true, text: 'Tablets' }} }}
      }}
    }}
  }});
}}

function yearlyFlow() {{
  const d = getAgg().yearly;
  const labels = d.map(y => y.label);
  let datasets;
  if (flowMode === 'external') {{
    datasets = [
      {{ label: 'Incoming (mu-kux)', data: d.map(y => y.flow_ext_in), backgroundColor: '#00d68f', stack: 'a' }},
      {{ label: 'Outgoing (ba-zi)', data: d.map(y => y.flow_ext_out), backgroundColor: '#ff6b6b', stack: 'a' }},
    ];
  }} else if (flowMode === 'internal') {{
    datasets = [
      {{ label: 'Internal (i3-dab5)', data: d.map(y => y.flow_internal), backgroundColor: '#666', stack: 'a' }},
    ];
  }} else {{
    datasets = [
      {{ label: 'Incoming (mu-kux)', data: d.map(y => y.flow_in), backgroundColor: '#00d68f', stack: 'a' }},
      {{ label: 'Outgoing (ba-zi)', data: d.map(y => y.flow_out), backgroundColor: '#ff6b6b', stack: 'a' }},
      {{ label: 'Internal (i3-dab5)', data: d.map(y => y.flow_internal), backgroundColor: '#666', stack: 'b' }},
    ];
  }}
  if (charts.yf) charts.yf.destroy();
  charts.yf = new Chart(document.getElementById('chart-yearly-flow'), {{
    type: 'bar',
    data: {{ labels, datasets }},
    options: {{
      responsive: true, maintainAspectRatio: false,
      plugins: {{
        legend: {{ position: 'top' }},
        tooltip: {{ callbacks: {{ label: (item) => item.dataset.label + ': ' + fmt(item.raw) }} }},
        annotation: {{ annotations: reignAnnotations(d) }}
      }},
      scales: {{
        x: {{ stacked: true, ticks: {{ maxRotation: 60, autoSkip: true, maxTicksLimit: 30, font: {{ size: 10 }} }} }},
        y: {{ stacked: true, beginAtZero: true, title: {{ display: true, text: 'Animals' }} }}
      }}
    }}
  }});
}}

function yearlyCats() {{
  const d = getAgg().yearly;
  const labels = d.map(y => y.label);
  const datasets = CAT_ORDER.filter(c => d.some(y => (y.cats[c] || 0) > 0)).map(c => ({{
    label: CAT_LABELS[c],
    data: d.map(y => y.cats[c] || 0),
    backgroundColor: CAT_COLORS[c],
    stack: 'a',
  }}));
  if (charts.yc) charts.yc.destroy();
  charts.yc = new Chart(document.getElementById('chart-yearly-cats'), {{
    type: 'bar',
    data: {{ labels, datasets }},
    options: {{
      responsive: true, maintainAspectRatio: false,
      plugins: {{
        legend: {{ position: 'top' }},
        tooltip: {{ mode: 'index', intersect: false, callbacks: {{ label: (item) => item.dataset.label + ': ' + fmt(item.raw) }} }},
        annotation: {{ annotations: reignAnnotations(d) }}
      }},
      scales: {{
        x: {{ stacked: true, ticks: {{ maxRotation: 60, autoSkip: true, maxTicksLimit: 30, font: {{ size: 10 }} }} }},
        y: {{ stacked: true, beginAtZero: true, title: {{ display: true, text: 'Animals' }} }}
      }}
    }}
  }});
}}

function monthlyTablets() {{
  const d = getAgg().monthly.slice(0, 12);
  const labels = d.map((_, i) => 'M' + (i + 1));
  if (charts.mt) charts.mt.destroy();
  charts.mt = new Chart(document.getElementById('chart-monthly-tablets'), {{
    type: 'bar',
    data: {{ labels, datasets: [{{ data: d.map(m => m.tablets), backgroundColor: '#4a9eff', borderWidth: 0 }}] }},
    options: {{
      responsive: true, maintainAspectRatio: false,
      plugins: {{
        legend: {{ display: false }},
        tooltip: {{ callbacks: {{
          title: (items) => {{
            const idx = items[0].dataIndex;
            const sName = SUMERIAN_MONTHS[idx + 1] || '';
            return 'M' + (idx+1) + (sName ? ' (' + sName + ')' : '');
          }}
        }} }}
      }},
      scales: {{
        x: {{ title: {{ display: true, text: 'Month' }} }},
        y: {{ beginAtZero: true, title: {{ display: true, text: 'Tablets' }} }}
      }}
    }}
  }});
}}

function monthlyAnimals() {{
  const d = getAgg().monthly.slice(0, 12);
  const labels = d.map((_, i) => 'M' + (i + 1));
  if (charts.ma) charts.ma.destroy();
  charts.ma = new Chart(document.getElementById('chart-monthly-animals'), {{
    type: 'bar',
    data: {{ labels, datasets: [{{ data: d.map(m => m.animals), backgroundColor: '#d4a853', borderWidth: 0 }}] }},
    options: {{
      responsive: true, maintainAspectRatio: false,
      plugins: {{
        legend: {{ display: false }},
        tooltip: {{ callbacks: {{
          title: (items) => {{
            const idx = items[0].dataIndex;
            const sName = SUMERIAN_MONTHS[idx + 1] || '';
            return 'M' + (idx+1) + (sName ? ' (' + sName + ')' : '');
          }}
        }} }}
      }},
      scales: {{
        x: {{ title: {{ display: true, text: 'Month' }} }},
        y: {{ beginAtZero: true, title: {{ display: true, text: 'Total Animals' }} }}
      }}
    }}
  }});
}}

function monthlyCats() {{
  const d = getAgg().monthly.slice(0, 12);
  const labels = d.map((_, i) => 'M' + (i + 1));
  const datasets = CAT_ORDER.filter(c => d.some(m => (m.cats[c] || 0) > 0)).map(c => ({{
    label: CAT_LABELS[c],
    data: d.map(m => m.cats[c] || 0),
    borderColor: CAT_COLORS[c],
    backgroundColor: CAT_COLORS[c] + '33',
    fill: true,
    tension: 0.3,
    pointRadius: 3,
  }}));
  if (charts.mc) charts.mc.destroy();
  charts.mc = new Chart(document.getElementById('chart-monthly-cats'), {{
    type: 'line',
    data: {{ labels, datasets }},
    options: {{
      responsive: true, maintainAspectRatio: false,
      plugins: {{ legend: {{ position: 'top' }} }},
      scales: {{
        x: {{ title: {{ display: true, text: 'Month' }} }},
        y: {{ beginAtZero: true, title: {{ display: true, text: 'Animals' }}, stacked: false }}
      }}
    }}
  }});
}}

// ── Heatmap (raw canvas) ──
function drawHeatmap() {{
  const metric = document.getElementById('heatmap-metric').value;
  const hmData = metric === 'animals' ? getAgg().heatmap_animals : getAgg().heatmap;

  // Determine year range
  const allYears = new Set();
  hmData.forEach(d => allYears.add(d.y));
  getAgg().yearly.forEach(y => allYears.add(y.abs_year));
  const years = Array.from(allYears).sort((a, b) => a - b);
  if (years.length === 0) return;
  const minYear = years[0];
  const maxYear = years[years.length - 1];
  const yearRange = [];
  for (let y = minYear; y <= maxYear; y++) yearRange.push(y);

  // Build lookup
  const lookup = {{}};
  hmData.forEach(d => {{ lookup[d.m + '_' + d.y] = d.n; }});

  // Find max value for color scale
  let maxVal = 0;
  hmData.forEach(d => {{ if (d.n > maxVal) maxVal = d.n; }});
  if (maxVal === 0) maxVal = 1;

  // Dimensions
  const cellW = Math.max(16, Math.min(28, Math.floor(1300 / yearRange.length)));
  const cellH = 28;
  const padL = 40;
  const padT = 40;
  const padR = 10;
  const padB = 10;
  const w = padL + yearRange.length * cellW + padR;
  const h = padT + 12 * cellH + padB;

  const canvas = document.getElementById('heatmap-canvas');
  canvas.width = w * 2;
  canvas.height = h * 2;
  canvas.style.width = w + 'px';
  canvas.style.height = h + 'px';
  const ctx = canvas.getContext('2d');
  ctx.scale(2, 2);
  ctx.clearRect(0, 0, w, h);

  // Color function: dark blue -> cyan -> yellow
  function heatColor(val) {{
    const t = Math.min(val / maxVal, 1);
    if (t === 0) return 'rgba(17,24,39,0.6)';
    let r, g, b;
    if (t < 0.5) {{
      const s = t / 0.5;
      r = Math.round(10 + s * 0);
      g = Math.round(30 + s * 190);
      b = Math.round(100 + s * 155);
    }} else {{
      const s = (t - 0.5) / 0.5;
      r = Math.round(10 + s * 245);
      g = Math.round(220 - s * 10);
      b = Math.round(255 - s * 200);
    }}
    return `rgb(${{r}},${{g}},${{b}})`;
  }}

  // Draw reign headers at top
  ctx.font = '10px Inter, sans-serif';
  ctx.textAlign = 'center';
  ctx.fillStyle = 'rgba(255,255,255,0.5)';
  let off = 0;
  REIGN_BOUNDS.forEach(rb => {{
    // Find column indices for this ruler's years
    const startIdx = yearRange.indexOf(rb.start);
    const endIdx = yearRange.indexOf(rb.end);
    if (startIdx >= 0 && endIdx >= 0) {{
      const x1 = padL + startIdx * cellW;
      const x2 = padL + (endIdx + 1) * cellW;
      ctx.fillText(rb.abbr, (x1 + x2) / 2, 12);
      // Draw thin separator
      if (startIdx > 0) {{
        ctx.strokeStyle = 'rgba(255,255,255,0.15)';
        ctx.lineWidth = 1;
        ctx.setLineDash([3, 3]);
        ctx.beginPath();
        ctx.moveTo(x1, padT);
        ctx.lineTo(x1, padT + 12 * cellH);
        ctx.stroke();
        ctx.setLineDash([]);
      }}
    }}
  }});

  // Draw year labels (every Nth)
  ctx.font = '9px Inter, sans-serif';
  ctx.fillStyle = 'rgba(255,255,255,0.4)';
  ctx.textAlign = 'center';
  const skipY = yearRange.length > 30 ? 2 : 1;
  yearRange.forEach((y, i) => {{
    if (i % skipY === 0) {{
      // Find ruler/year for label
      let lbl = '';
      let cumOff = 0;
      for (const rb of RULERS) {{
        if (cumOff < y && y <= cumOff + rb.length) {{
          lbl = (y - cumOff).toString();
          break;
        }}
        cumOff += rb.length;
      }}
      ctx.fillText(lbl, padL + i * cellW + cellW / 2, padT - 4);
    }}
  }});

  // Draw month labels
  ctx.textAlign = 'right';
  ctx.fillStyle = 'rgba(255,255,255,0.5)';
  ctx.font = '10px Inter, sans-serif';
  for (let m = 1; m <= 12; m++) {{
    ctx.fillText('M' + m, padL - 6, padT + (m - 1) * cellH + cellH / 2 + 4);
  }}

  // Draw cells
  yearRange.forEach((y, col) => {{
    for (let m = 1; m <= 12; m++) {{
      const val = lookup[m + '_' + y] || 0;
      const x = padL + col * cellW;
      const yy = padT + (m - 1) * cellH;
      ctx.fillStyle = heatColor(val);
      ctx.fillRect(x + 0.5, yy + 0.5, cellW - 1, cellH - 1);
    }}
  }});

  // Store data for tooltip
  canvas._hmMeta = {{ yearRange, padL, padT, cellW, cellH, lookup, metric, maxVal }};

  // Draw legend
  const legendEl = document.getElementById('heatmap-legend');
  const gradCanvas = document.createElement('canvas');
  gradCanvas.width = 400;
  gradCanvas.height = 24;
  gradCanvas.style.width = '200px';
  gradCanvas.style.height = '12px';
  gradCanvas.style.borderRadius = '3px';
  const gCtx = gradCanvas.getContext('2d');
  for (let i = 0; i < 200; i++) {{
    gCtx.fillStyle = heatColor((i / 199) * maxVal);
    gCtx.fillRect(i * 2, 0, 2, 24);
  }}
  legendEl.innerHTML = '<span>0</span>';
  legendEl.appendChild(gradCanvas);
  const maxLabel = document.createElement('span');
  maxLabel.textContent = fmt(maxVal);
  legendEl.appendChild(maxLabel);
  const unitLabel = document.createElement('span');
  unitLabel.style.marginLeft = '8px';
  unitLabel.textContent = metric === 'animals' ? '(animals per cell)' : '(tablets per cell)';
  legendEl.appendChild(unitLabel);
}}

// Heatmap tooltip
(function() {{
  const canvas = document.getElementById('heatmap-canvas');
  const tooltip = document.getElementById('hm-tooltip');
  canvas.addEventListener('mousemove', function(e) {{
    const meta = canvas._hmMeta;
    if (!meta) return;
    const rect = canvas.getBoundingClientRect();
    const x = e.clientX - rect.left;
    const y = e.clientY - rect.top;
    const col = Math.floor((x - meta.padL) / meta.cellW);
    const row = Math.floor((y - meta.padT) / meta.cellH);
    if (col >= 0 && col < meta.yearRange.length && row >= 0 && row < 12) {{
      const ay = meta.yearRange[col];
      const m = row + 1;
      const val = meta.lookup[m + '_' + ay] || 0;
      // Find period label
      let lbl = 'Y' + ay;
      let cumOff = 0;
      for (const rb of RULERS) {{
        if (cumOff < ay && ay <= cumOff + rb.length) {{
          lbl = rb.abbr + '.' + String(ay - cumOff).padStart(2, '0');
          break;
        }}
        cumOff += rb.length;
      }}
      const sName = SUMERIAN_MONTHS[m] || '';
      tooltip.style.display = 'block';
      tooltip.style.left = (e.clientX + 12) + 'px';
      tooltip.style.top = (e.clientY - 20) + 'px';
      tooltip.innerHTML = '<strong>' + lbl + ', M' + m + '</strong>' +
        (sName ? ' <span style="color:var(--text-dim)">(' + sName + ')</span>' : '') +
        '<br>' + fmt(val) + ' ' + meta.metric;
    }} else {{
      tooltip.style.display = 'none';
    }}
  }});
  canvas.addEventListener('mouseleave', function() {{
    tooltip.style.display = 'none';
  }});
}})();

document.getElementById('heatmap-metric').addEventListener('change', drawHeatmap);

function speciesPie() {{
  const totals = {{}};
  getAgg().yearly.forEach(y => {{
    CAT_ORDER.forEach(c => {{ totals[c] = (totals[c] || 0) + (y.cats[c] || 0); }});
  }});
  const active = CAT_ORDER.filter(c => totals[c] > 0);
  if (charts.sp) charts.sp.destroy();
  charts.sp = new Chart(document.getElementById('chart-species-pie'), {{
    type: 'doughnut',
    data: {{
      labels: active.map(c => CAT_LABELS[c]),
      datasets: [{{ data: active.map(c => totals[c]), backgroundColor: active.map(c => CAT_COLORS[c]), borderWidth: 1, borderColor: '#111827' }}]
    }},
    options: {{
      responsive: true, maintainAspectRatio: false,
      plugins: {{
        legend: {{ position: 'right', labels: {{ font: {{ size: 11 }} }} }},
        tooltip: {{ callbacks: {{ label: (item) => {{
          const total = item.dataset.data.reduce((a, b) => a + b, 0);
          return item.label + ': ' + fmt(item.raw) + ' (' + (item.raw / total * 100).toFixed(1) + '%)';
        }} }} }}
      }}
    }}
  }});
}}

function rulerComp() {{
  const d = getAgg().ruler_composition;
  const labels = d.map(r => r.abbr);
  const datasets = CAT_ORDER.filter(c => d.some(r => (r.cats[c] || 0) > 0)).map(c => ({{
    label: CAT_LABELS[c],
    data: d.map(r => {{
      const total = r.total || 1;
      return ((r.cats[c] || 0) / total * 100).toFixed(1);
    }}),
    backgroundColor: CAT_COLORS[c],
  }}));
  if (charts.rc) charts.rc.destroy();
  charts.rc = new Chart(document.getElementById('chart-ruler-comp'), {{
    type: 'bar',
    data: {{ labels, datasets }},
    options: {{
      responsive: true, maintainAspectRatio: false,
      indexAxis: 'y',
      plugins: {{ legend: {{ position: 'top' }},
        tooltip: {{ callbacks: {{ label: (item) => item.dataset.label + ': ' + item.raw + '%' }} }}
      }},
      scales: {{
        x: {{ stacked: true, max: 100, title: {{ display: true, text: '% of animals' }} }},
        y: {{ stacked: true }}
      }}
    }}
  }});
}}

function deitiesRank() {{
  const d = getAgg().deities.slice(0, 20);
  const labels = d.map(g => g.name.replace(/\\{{d\\}}/g, 'd'));
  if (charts.dr) charts.dr.destroy();
  charts.dr = new Chart(document.getElementById('chart-deities-rank'), {{
    type: 'bar',
    data: {{
      labels,
      datasets: [{{ data: d.map(g => g.count), backgroundColor: '#d4a853', borderWidth: 0 }}]
    }},
    options: {{
      responsive: true, maintainAspectRatio: false,
      indexAxis: 'y',
      plugins: {{ legend: {{ display: false }},
        tooltip: {{ callbacks: {{ label: (item) => fmt(item.raw) + ' attestations' }} }}
      }},
      scales: {{
        x: {{ beginAtZero: true, title: {{ display: true, text: 'Tablet attestations' }} }},
        y: {{ ticks: {{ font: {{ size: 11 }} }} }}
      }}
    }}
  }});
}}

function deityAnimals() {{
  const d = getAgg().deities.slice(0, 15);
  const labels = d.map(g => g.name.replace(/\\{{d\\}}/g, 'd'));
  const datasets = CAT_ORDER.filter(c => d.some(g => (g.by_animal[c] || 0) > 0)).map(c => ({{
    label: CAT_LABELS[c],
    data: d.map(g => g.by_animal[c] || 0),
    backgroundColor: CAT_COLORS[c],
  }}));
  if (charts.da) charts.da.destroy();
  charts.da = new Chart(document.getElementById('chart-deity-animals'), {{
    type: 'bar',
    data: {{ labels, datasets }},
    options: {{
      responsive: true, maintainAspectRatio: false,
      indexAxis: 'y',
      plugins: {{ legend: {{ position: 'top' }} }},
      scales: {{
        x: {{ stacked: true, title: {{ display: true, text: 'Animals' }} }},
        y: {{ stacked: true, ticks: {{ font: {{ size: 11 }} }} }}
      }}
    }}
  }});
}}

function deityMonths() {{
  const hm = getAgg().deity_month_heatmap;
  const labels = Array.from({{ length: 12 }}, (_, i) => 'M' + (i + 1));
  const datasets = hm.map((row, i) => {{
    const hue = (i / hm.length * 360);
    const color = `hsl(${{hue}}, 65%, 55%)`;
    return {{
      label: row.name.replace(/\\{{d\\}}/g, 'd'),
      data: labels.map((_, m) => row.months[m + 1] || 0),
      borderColor: color,
      backgroundColor: 'transparent',
      tension: 0.3,
      pointRadius: 3,
      borderWidth: 2,
    }};
  }});
  if (charts.dm) charts.dm.destroy();
  charts.dm = new Chart(document.getElementById('chart-deity-months'), {{
    type: 'line',
    data: {{ labels, datasets }},
    options: {{
      responsive: true, maintainAspectRatio: false,
      plugins: {{ legend: {{ position: 'right', labels: {{ font: {{ size: 10 }} }} }} }},
      scales: {{
        x: {{ title: {{ display: true, text: 'Month' }} }},
        y: {{ beginAtZero: true, title: {{ display: true, text: 'Attestations' }} }}
      }}
    }}
  }});
}}

function nigaDeities() {{
  const d = getAgg().deities.slice(0, 15);
  const labels = d.map(g => g.name.replace(/\\{{d\\}}/g, 'd'));
  const nigaPct = d.map(g => {{
    const total = g.niga_count + g.regular_count;
    return total > 0 ? (g.niga_count / total * 100).toFixed(1) : 0;
  }});
  const regularPct = d.map(g => {{
    const total = g.niga_count + g.regular_count;
    return total > 0 ? (g.regular_count / total * 100).toFixed(1) : 0;
  }});
  if (charts.nd) charts.nd.destroy();
  charts.nd = new Chart(document.getElementById('chart-niga-deities'), {{
    type: 'bar',
    data: {{
      labels,
      datasets: [
        {{ label: 'Niga (fattened)', data: nigaPct, backgroundColor: '#d4a853' }},
        {{ label: 'Regular', data: regularPct, backgroundColor: '#444' }},
      ]
    }},
    options: {{
      responsive: true, maintainAspectRatio: false,
      indexAxis: 'y',
      plugins: {{
        legend: {{ position: 'top' }},
        tooltip: {{ callbacks: {{
          label: (item) => {{
            const idx = item.dataIndex;
            const g = d[idx];
            if (item.datasetIndex === 0) return 'Niga: ' + item.raw + '% (' + fmt(g.niga_count) + ' animals)';
            return 'Regular: ' + item.raw + '% (' + fmt(g.regular_count) + ' animals)';
          }}
        }} }}
      }},
      scales: {{
        x: {{ stacked: true, max: 100, title: {{ display: true, text: '% of offerings' }} }},
        y: {{ stacked: true, ticks: {{ font: {{ size: 11 }} }} }}
      }}
    }}
  }});
}}

function nigaCats() {{
  const gn = getAgg().global_niga_by_cat;
  const cats = CAT_ORDER.filter(c => gn[c] && (gn[c].niga + gn[c].regular) > 0);
  const labels = cats.map(c => CAT_LABELS[c]);
  const nigaPct = cats.map(c => gn[c].pct_niga);
  const regPct = cats.map(c => (100 - gn[c].pct_niga).toFixed(1));
  if (charts.nc) charts.nc.destroy();
  charts.nc = new Chart(document.getElementById('chart-niga-cats'), {{
    type: 'bar',
    data: {{
      labels,
      datasets: [
        {{ label: 'Niga (fattened)', data: nigaPct, backgroundColor: '#d4a853' }},
        {{ label: 'Regular', data: regPct, backgroundColor: '#444' }},
      ]
    }},
    options: {{
      responsive: true, maintainAspectRatio: false,
      indexAxis: 'y',
      plugins: {{
        legend: {{ position: 'top' }},
        tooltip: {{ callbacks: {{
          label: (item) => {{
            const c = cats[item.dataIndex];
            const info = gn[c];
            if (item.datasetIndex === 0) return 'Niga: ' + item.raw + '% (' + fmt(info.niga) + ')';
            return 'Regular: ' + item.raw + '% (' + fmt(info.regular) + ')';
          }}
        }} }}
      }},
      scales: {{
        x: {{ stacked: true, max: 100, title: {{ display: true, text: '% of total' }} }},
        y: {{ stacked: true, ticks: {{ font: {{ size: 11 }} }} }}
      }}
    }}
  }});
}}

function bureauTablets() {{
  const d = getAgg().bureaus;
  const labels = d.map(b => BUREAU_LABELS[b.code] || b.code);
  const colors = d.map(b => BUREAU_COLORS[b.code] || '#666');
  if (charts.bt) charts.bt.destroy();
  charts.bt = new Chart(document.getElementById('chart-bureau-tablets'), {{
    type: 'bar',
    data: {{ labels, datasets: [{{ data: d.map(b => b.tablets), backgroundColor: colors, borderWidth: 0 }}] }},
    options: {{
      responsive: true, maintainAspectRatio: false,
      plugins: {{ legend: {{ display: false }},
        tooltip: {{ callbacks: {{ label: (item) => fmt(item.raw) + ' tablets' }} }}
      }},
      scales: {{ y: {{ beginAtZero: true }} }}
    }}
  }});
}}

function bureauAnimals() {{
  const d = getAgg().bureaus;
  const labels = d.map(b => BUREAU_LABELS[b.code] || b.code);
  const colors = d.map(b => BUREAU_COLORS[b.code] || '#666');
  if (charts.ba) charts.ba.destroy();
  charts.ba = new Chart(document.getElementById('chart-bureau-animals'), {{
    type: 'bar',
    data: {{ labels, datasets: [{{ data: d.map(b => b.animals), backgroundColor: colors, borderWidth: 0 }}] }},
    options: {{
      responsive: true, maintainAspectRatio: false,
      plugins: {{ legend: {{ display: false }},
        tooltip: {{ callbacks: {{ label: (item) => fmt(item.raw) + ' animals' }} }}
      }},
      scales: {{ y: {{ beginAtZero: true }} }}
    }}
  }});
}}

function bureauComp() {{
  const d = getAgg().bureaus.filter(b => b.code !== '?');
  const labels = d.map(b => BUREAU_LABELS[b.code]);
  const datasets = CAT_ORDER.filter(c => d.some(b => (b.by_cat[c] || 0) > 0)).map(c => ({{
    label: CAT_LABELS[c],
    data: d.map(b => {{
      const total = b.animals || 1;
      return ((b.by_cat[c] || 0) / total * 100).toFixed(1);
    }}),
    backgroundColor: CAT_COLORS[c],
  }}));
  if (charts.bc) charts.bc.destroy();
  charts.bc = new Chart(document.getElementById('chart-bureau-comp'), {{
    type: 'bar',
    data: {{ labels, datasets }},
    options: {{
      responsive: true, maintainAspectRatio: false,
      indexAxis: 'y',
      plugins: {{ legend: {{ position: 'top' }},
        tooltip: {{ callbacks: {{ label: (item) => item.dataset.label + ': ' + item.raw + '%' }} }}
      }},
      scales: {{
        x: {{ stacked: true, max: 100, title: {{ display: true, text: '% of animals' }} }},
        y: {{ stacked: true }}
      }}
    }}
  }});
}}

function officialsSrc() {{
  const d = getAgg().officials_source.slice(0, 15);
  const labels = d.map(o => o.name);
  if (charts.os) charts.os.destroy();
  charts.os = new Chart(document.getElementById('chart-officials-src'), {{
    type: 'bar',
    data: {{ labels, datasets: [{{ data: d.map(o => o.count), backgroundColor: '#4a9eff', borderWidth: 0 }}] }},
    options: {{
      responsive: true, maintainAspectRatio: false,
      indexAxis: 'y',
      plugins: {{ legend: {{ display: false }},
        tooltip: {{ callbacks: {{ label: (item) => fmt(item.raw) + ' tablets as source' }} }}
      }},
      scales: {{
        x: {{ beginAtZero: true }},
        y: {{ ticks: {{ font: {{ size: 11, family: "'JetBrains Mono', monospace" }} }} }}
      }}
    }}
  }});
}}

function officialsRcv() {{
  const d = getAgg().officials_receiver.slice(0, 15);
  const labels = d.map(o => o.name);
  if (charts.or_c) charts.or_c.destroy();
  charts.or_c = new Chart(document.getElementById('chart-officials-rcv'), {{
    type: 'bar',
    data: {{ labels, datasets: [{{ data: d.map(o => o.count), backgroundColor: '#00d68f', borderWidth: 0 }}] }},
    options: {{
      responsive: true, maintainAspectRatio: false,
      indexAxis: 'y',
      plugins: {{ legend: {{ display: false }},
        tooltip: {{ callbacks: {{ label: (item) => fmt(item.raw) + ' tablets as receiver' }} }}
      }},
      scales: {{
        x: {{ beginAtZero: true }},
        y: {{ ticks: {{ font: {{ size: 11, family: "'JetBrains Mono', monospace" }} }} }}
      }}
    }}
  }});
}}

function officialTimeline() {{
  const d = getAgg().official_timeline.slice(0, 15);
  // Use floating bar chart: each bar from first_year to last_year
  const labels = d.map(o => o.name);
  const barData = d.map(o => [o.first_year, o.last_year]);
  const colors = d.map(o => BUREAU_COLORS[o.bureau] || '#666');

  // Build year-label lookup for tooltip
  function yearLabel(ay) {{
    let cumOff = 0;
    for (const rb of RULERS) {{
      if (cumOff < ay && ay <= cumOff + rb.length) {{
        return rb.abbr + '.' + String(ay - cumOff).padStart(2, '0');
      }}
      cumOff += rb.length;
    }}
    return 'Y' + ay;
  }}

  if (charts.ot) charts.ot.destroy();
  charts.ot = new Chart(document.getElementById('chart-official-timeline'), {{
    type: 'bar',
    data: {{
      labels,
      datasets: [{{
        data: barData,
        backgroundColor: colors,
        borderWidth: 0,
        borderSkipped: false,
      }}]
    }},
    options: {{
      responsive: true, maintainAspectRatio: false,
      indexAxis: 'y',
      plugins: {{
        legend: {{ display: false }},
        tooltip: {{ callbacks: {{
          label: (item) => {{
            const o = d[item.dataIndex];
            return yearLabel(o.first_year) + ' to ' + yearLabel(o.last_year) + ' (' + fmt(o.count) + ' attestations)';
          }}
        }} }},
        annotation: {{
          annotations: (function() {{
            const a = {{}};
            let cumOff = 0;
            RULERS.forEach((rb, i) => {{
              if (i > 0) {{
                a['reign_tl_' + i] = {{
                  type: 'line',
                  xMin: cumOff + 0.5,
                  xMax: cumOff + 0.5,
                  borderColor: 'rgba(255,255,255,0.15)',
                  borderWidth: 1,
                  borderDash: [3, 3],
                  label: {{
                    display: true,
                    content: rb.abbr,
                    position: 'start',
                    color: 'rgba(255,255,255,0.4)',
                    font: {{ size: 9 }},
                    backgroundColor: 'transparent',
                  }}
                }};
              }}
              cumOff += rb.length;
            }});
            return a;
          }})()
        }}
      }},
      scales: {{
        x: {{
          type: 'linear',
          title: {{ display: true, text: 'Absolute year' }},
          ticks: {{
            callback: function(val) {{ return yearLabel(val); }},
            maxTicksLimit: 20,
          }}
        }},
        y: {{ ticks: {{ font: {{ size: 11 }} }} }}
      }}
    }}
  }});
}}

function txTypes() {{
  const d = getAgg().tx_types;
  const labels = d.map(t => t.name);
  const colors = d.map(t => t.flow === 'in' ? '#00d68f' : t.flow === 'out' ? '#ff6b6b' : t.flow === 'internal' ? '#666' : '#999');
  if (charts.tt) charts.tt.destroy();
  charts.tt = new Chart(document.getElementById('chart-tx-types'), {{
    type: 'bar',
    data: {{ labels, datasets: [{{ data: d.map(t => t.count), backgroundColor: colors, borderWidth: 0 }}] }},
    options: {{
      responsive: true, maintainAspectRatio: false,
      indexAxis: 'y',
      plugins: {{ legend: {{ display: false }},
        tooltip: {{ callbacks: {{ label: (item) => fmt(item.raw) + ' tablets (' + d[item.dataIndex].flow + ')' }} }}
      }},
      scales: {{
        x: {{ beginAtZero: true }},
        y: {{ ticks: {{ font: {{ size: 11 }} }} }}
      }}
    }}
  }});
}}

function destinations() {{
  const d = getAgg().destinations.slice(0, 15);
  const labels = d.map(t => t.name);
  if (charts.dst) charts.dst.destroy();
  charts.dst = new Chart(document.getElementById('chart-destinations'), {{
    type: 'bar',
    data: {{ labels, datasets: [{{ data: d.map(t => t.count), backgroundColor: '#56B4E9', borderWidth: 0 }}] }},
    options: {{
      responsive: true, maintainAspectRatio: false,
      indexAxis: 'y',
      plugins: {{ legend: {{ display: false }},
        tooltip: {{ callbacks: {{ label: (item) => fmt(item.raw) + ' attestations (' + fmt(d[item.dataIndex].animals) + ' animals)' }} }}
      }},
      scales: {{
        x: {{ beginAtZero: true }},
        y: {{ ticks: {{ font: {{ size: 11 }} }} }}
      }}
    }}
  }});
}}

// ── Methodology section ──
function renderMethodology() {{
  // Corpus stats table
  const sAll = DATA.all.stats;
  const sFlt = DATA.filtered.stats;
  const s = getAgg().stats;
  const grid = document.getElementById('method-corpus-grid');
  const rows = [
    ['Total tablets in corpus', fmt(sAll.total_tablets)],
    ['With transliteration', fmt(sAll.total_tablets - sAll.no_translit) + ' (' + ((sAll.total_tablets - sAll.no_translit) / sAll.total_tablets * 100).toFixed(1) + '%)'],
    ['Without transliteration', fmt(sAll.no_translit)],
    ['Dated tablets', fmt(sAll.dated_tablets)],
    ['su-nigin (summary) tablets', fmt(sAll.has_sum_count)],
    ['sa3-bi-ta (sub-disbursement) tablets', fmt(sAll.has_sub_count)],
    ['Excluded from filtered set', fmt(sAll.total_tablets - sFlt.total_tablets)],
    ['Total animals (certain)', fmt(sAll.total_certain)],
    ['Total animals (uncertain)', fmt(sAll.total_uncertain)],
    ['Certainty rate', (sAll.certainty_rate * 100).toFixed(1) + '%'],
    ['Status: complete', fmt(sAll.status_complete)],
    ['Status: incomplete', fmt(sAll.status_incomplete)],
    ['Mean preservation score', (sAll.mean_preservation * 100).toFixed(1) + '%'],
    ['Median preservation score', (sAll.median_preservation * 100).toFixed(1) + '%'],
    ['Preservation >= 90%', fmt(sAll.pres_above_90) + ' (' + (sAll.pres_above_90 / sAll.total_tablets * 100).toFixed(1) + '%)'],
    ['Preservation >= 80%', fmt(sAll.pres_above_80) + ' (' + (sAll.pres_above_80 / sAll.total_tablets * 100).toFixed(1) + '%)'],
    ['Ground truth tablets', fmt(METHOD.ground_truth_count)],
    ['Ground truth accuracy', METHOD.ground_truth_accuracy],
  ];
  grid.innerHTML = rows.map(([l, v]) =>
    `<div class="method-stat"><span class="ms-label">${{l}}</span><span class="ms-value">${{v}}</span></div>`
  ).join('');

  // Sensitivity panel
  const sensAll = DATA.all.sensitivity;
  const sensFlt = DATA.filtered.sensitivity;
  const panel = document.getElementById('sensitivity-panel');
  panel.innerHTML = `
    <div class="sensitivity-col">
      <h5>All tablets (n=${{fmt(DATA.all.stats.total_tablets)}})</h5>
      <div class="s-row"><span class="s-label">Monthly peak</span><span>M${{sensAll.monthly_peak}}</span></div>
      <div class="s-row"><span class="s-label">Monthly trough</span><span>M${{sensAll.monthly_trough}}</span></div>
      <div class="s-row"><span class="s-label">Peak/trough ratio</span><span>${{sensAll.peak_trough_ratio}}x</span></div>
      <div class="s-row"><span class="s-label">Top 3 deities</span><span>${{sensAll.top3_deities.map(d => d.replace(/\\{{d\\}}/g, 'd')).join(', ')}}</span></div>
      <div class="s-row"><span class="s-label">Top 20 tablet concentration</span><span>${{DATA.all.concentration.top20_pct}}% of animals</span></div>
    </div>
    <div class="sensitivity-col">
      <h5>Filtered tablets (n=${{fmt(DATA.filtered.stats.total_tablets)}})</h5>
      <div class="s-row"><span class="s-label">Monthly peak</span><span>M${{sensFlt.monthly_peak}}</span></div>
      <div class="s-row"><span class="s-label">Monthly trough</span><span>M${{sensFlt.monthly_trough}}</span></div>
      <div class="s-row"><span class="s-label">Peak/trough ratio</span><span>${{sensFlt.peak_trough_ratio}}x</span></div>
      <div class="s-row"><span class="s-label">Top 3 deities</span><span>${{sensFlt.top3_deities.map(d => d.replace(/\\{{d\\}}/g, 'd')).join(', ')}}</span></div>
      <div class="s-row"><span class="s-label">Top 20 tablet concentration</span><span>${{DATA.filtered.concentration.top20_pct}}% of animals</span></div>
    </div>
  `;

  // Concentration info
  document.getElementById('concentration-info').innerHTML = `
    <div style="font-size:13px;line-height:1.8;">
      <div class="method-stat"><span class="ms-label">Before filtering: top 20 tablets</span><span class="ms-value">${{DATA.all.concentration.top20_pct}}% of all animals</span></div>
      <div class="method-stat"><span class="ms-label">After filtering: top 20 tablets</span><span class="ms-value">${{DATA.filtered.concentration.top20_pct}}% of all animals</span></div>
    </div>
    <div class="insight" style="margin-top:8px;">
      Filtering out summary and sub-disbursement tablets reduces concentration risk substantially,
      confirming that <strong>su-nigin</strong> tablets aggregate large totals that would otherwise distort distributions.
    </div>
  `;

  // Exclusion notes
  document.getElementById('exclusion-notes').innerHTML =
    'Tablets without transliterations: <strong>' + fmt(sAll.no_translit) + '</strong> (present in CDLI catalogue but no ATF text available). ' +
    'Undatable tablets (missing ruler or year). ' +
    'Wool, textile, and commodity records that pass through Drehem but are not livestock. ' +
    'Tablets where total_animals = 0 and no animals_detail could be parsed.';
}}

// ── Render all ──
function renderAll() {{
  updateStats();
  yearlyTablets();
  yearlyFlow();
  yearlyCats();
  monthlyTablets();
  monthlyAnimals();
  monthlyCats();
  drawHeatmap();
  speciesPie();
  rulerComp();
  deitiesRank();
  deityAnimals();
  deityMonths();
  nigaDeities();
  nigaCats();
  bureauTablets();
  bureauAnimals();
  bureauComp();
  officialsSrc();
  officialsRcv();
  officialTimeline();
  txTypes();
  destinations();
  renderMethodology();
}}

// ── Filter toggles ──
function updateFilter() {{
  const exSum = document.getElementById('filter-sum').checked;
  const exSub = document.getElementById('filter-sub').checked;
  const statusEl = document.getElementById('filter-status');
  if (exSum || exSub) {{
    currentData = 'filtered';
    const parts = [];
    if (exSum) parts.push('su-nigin');
    if (exSub) parts.push('sa3-bi-ta');
    statusEl.textContent = 'Filtered: excludes ' + parts.join(' & ') + ' tablets';
  }} else {{
    currentData = 'all';
    statusEl.textContent = 'Showing all tablets (no filters)';
  }}
  renderAll();
}}

document.getElementById('filter-sum').addEventListener('change', updateFilter);
document.getElementById('filter-sub').addEventListener('change', updateFilter);
document.getElementById('flow-filter').addEventListener('change', function() {{
  flowMode = this.value;
  yearlyFlow();
}});

// ── Init ──
renderAll();
</script>
</body>
</html>"""
    return html


# ── Main ─────────────────────────────────────────────────────────────────────

def main(input_path=None, output_path=None, open_browser=None):
    input_path = input_path or EXTRACTED
    output_path = output_path or OUTPUT
    if open_browser is None:
        open_browser = "--open" in sys.argv

    print("Loading data from", input_path)
    tablets = load_data(input_path)
    print(f"  Loaded {len(tablets)} tablet records")

    print("Computing aggregations...")
    agg = compute_aggregations(tablets, input_path)
    print(f"  All: {agg['all']['stats']['total_tablets']} tablets, {agg['all']['stats']['total_animals']:,} animals")
    print(f"  Filtered: {agg['filtered']['stats']['total_tablets']} tablets, {agg['filtered']['stats']['total_animals']:,} animals")

    print("Generating HTML dashboard...")
    html = generate_html(agg)
    output_path.write_text(html, encoding="utf-8")
    print(f"  Written to {output_path}")
    print(f"  File size: {output_path.stat().st_size / 1024:.0f} KB")

    if open_browser:
        webbrowser.open(f"file://{output_path}")
        print("  Opened in browser")


if __name__ == "__main__":
    main()
