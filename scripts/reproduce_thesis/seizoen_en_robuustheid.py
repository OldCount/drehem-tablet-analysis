#!/usr/bin/env python3
"""
seizoen_en_robuustheid.py — reproduceert de permutatietoets achter figuur 4b
(maandprofiel van de offerdieren) en de robuustheidscontrole uit de
robuustheidsvoetnoot bij paragraaf 3.3.

Twee nulmodellen:
  UNIFORM     — elk tablet krijgt een gelijkmatig getrokken maand (1..12).
                Dit is de toets in figv3_figuur4_seizoen_dieren.py.
  CONDITIONEEL — maanden worden getrokken ∝ het werkelijke aantal dagcorpus-
                tabletten per maand, zodat een ongelijke overlevering per
                maand niet ten onrechte als feest telt.

De vier voorspelde feestcellen (Ninurta II, Inanna X, Enlil XII, Ninlil XII)
blijven onder beide nullen significant. Zie
logs/2026-06-13_permutatie_overlevingsbias.md.

Draaien vanuit deze map:  python3 seizoen_en_robuustheid.py   (vereist numpy)
"""
import sys, csv
from pathlib import Path
import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "figures"))  # scripts/figures/ op het pad
from fig_style_v3 import DEITIES
from drehem import config

NIEUW = config.THESIS_EXTRACTED_CORRECTED
B = 20000
SEED = 11
MONTH_NL = ["", "I", "II", "III", "IV", "V", "VI", "VII", "VIII", "IX", "X", "XI", "XII"]

def clean_daily_dieren(t, m=500):
    return [x for x in t if x["has_summary_line"] == "0" and x["has_sza3_bi_ta"] == "0"
            and x["total_animals_certain"] and 0 < int(x["total_animals_certain"]) <= m
            and x["ruler"] and x["regnal_year"] and int(x.get("month_span") or 1) == 1]

def parse_alloc(field):
    out = {}
    for part in (field or "").split("; "):
        if "×" in part:
            n, _, key = part.partition("×")
            try: out[key.strip()] = int(n)
            except ValueError: pass
    return out

clean = clean_daily_dieren(list(csv.DictReader(open(NIEUW, encoding="utf-8"))))

# bijdragende offer-tabletten per godheid [(maand, dieren)] + maandverdeling dagcorpus
contrib = {atf: [] for atf, _ in DEITIES}
day_month = np.zeros(12)
for t in clean:
    if not t["month_number"]:
        continue
    try: mm = int(t["month_number"])
    except ValueError: continue
    if not 1 <= mm <= 12:
        continue
    day_month[mm - 1] += 1
    alloc = parse_alloc(t.get("deity_offerings", ""))
    for atf, _ in DEITIES:
        if alloc.get(atf, 0) > 0:
            contrib[atf].append((mm, alloc[atf]))

p_uniform = np.ones(12) / 12
p_cond = day_month / day_month.sum()
print("Maandverdeling dagcorpus-tabletten (uniform = 8,3%):")
print("  " + "  ".join(f"{MONTH_NL[m+1]}:{p_cond[m]*100:.1f}" for m in range(12)))

rng = np.random.default_rng(SEED)
def test_cell(pairs, month, probs):
    sizes = np.array([n for _, n in pairs])
    total = sizes.sum()
    obs = sum(n for m, n in pairs if m == month) / (total / 12)
    draws = rng.choice(np.arange(1, 13), size=(B, len(sizes)), p=probs)
    vals = (np.where(draws == month, sizes, 0).sum(axis=1)) / (total / 12)
    return obs, float(np.percentile(vals, 97.5)), (1 + int(np.sum(vals >= obs))) / (B + 1)

CELLEN = [("Enlil", 12), ("Ninlil", 12), ("Inanna", 10), ("Ninurta", 2)]
atf_van = {nl: atf for atf, nl in DEITIES}

print(f"\n{'cel':14}{'obs':>6}{'  UNIFORM band/p':>22}{'  CONDITIONEEL band/p':>24}")
for nl, m in CELLEN:
    pairs = contrib[atf_van[nl]]
    o, bu, pu = test_cell(pairs, m, p_uniform)
    _, bc, pc = test_cell(pairs, m, p_cond)
    vu = "✓" if o >= bu else "·"
    vc = "✓" if o >= bc else "·"
    print(f"{nl+' '+MONTH_NL[m]:14}{o:6.2f}   {bu:5.2f} / {pu:6.4f} {vu}   {bc:5.2f} / {pc:6.4f} {vc}")
    assert o >= bu, f"{nl} {m} faalt onder uniforme nul"
    assert o >= bc, f"{nl} {m} faalt onder conditionele nul"

print("\nOK — alle vier feestcellen overleven beide nulmodellen.")
