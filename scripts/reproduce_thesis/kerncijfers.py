#!/usr/bin/env python3
"""
kerncijfers.py — reproduceert de hoofdgetallen van scriptie-paragraaf 3.1
(figuur 2) en 3.2 (samenstelling), zonder figuren te tekenen. Snel en met
ingebouwde controles.

Draaien vanuit deze map:  python3 kerncijfers.py
"""
import sys
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "figures"))  # scripts/figures/ op het pad
import fig_style_v3
from drehem import config
fig_style_v3.EXTRACTED = config.THESIS_EXTRACTED_CORRECTED
from fig_style_v3 import load, clean_daily, parse_cat

rows = load()  # NIEUW.csv: ša3-bi-ta-gecorrigeerde extractie

# --- Figuur 2: transactietype-decompositie (volledig corpus) -----------------
# Classificatieregel identiek aan figv3_figuur2_transactietypen.py
RULE = {
    "transfer": "i3-dab5", "sub_disbursement": "samenvattend",
    "running_account": "samenvattend", "deficit_account": "samenvattend",
    "expenditure": "ba-zi", "delivery": "mu-kux", "royal_delivery": "mu-kux",
    "receipt": "szu ba-ti", "": "overig", "regular_offering": "overig",
    "birth_record": "overig",
}
tot = Counter()
for r in rows:
    tot[RULE[r["transaction_type"]]] += int(r["total_animals_certain"] or 0)
corpus = sum(tot.values())
print("FIGUUR 2 — geregistreerde dieren naar transactietype (volledig corpus)")
print(f"  corpustotaal (zeker gelezen): {corpus:,}")
VERWACHT = {"i3-dab5": 32, "samenvattend": 17, "ba-zi": 23,
            "mu-kux": 12, "szu ba-ti": 8, "overig": 7}
for k in sorted(tot, key=lambda x: -tot[x]):
    pct = tot[k] / corpus * 100
    print(f"  {k:14s} {tot[k]:>9,}  {pct:5.2f}%  (scriptie {VERWACHT[k]}%)")
    assert round(pct) == VERWACHT[k], (k, round(pct), VERWACHT[k])
assert corpus == 1_564_165, corpus

# --- Zuivere overdracht tussen twee kantoren (§3.1, "twintig procent") --------
def hoofdkantoor(label):
    for pre, code in (("Chief", "C"), ("Disbursal", "D"),
                      ("Shepherds", "S"), ("DeadAnimals", "X")):
        if label.startswith(pre):
            return code
    return None

cross = sum(int(r["total_animals_certain"] or 0) for r in rows
            if (a := hoofdkantoor(r["source_office"])) and
               (b := hoofdkantoor(r["receiver_office"])) and a != b)
print(f"\nZuivere kantooroverdracht (verschillende kantoren): "
      f"{cross:,} = {cross / corpus * 100:.1f}% van het corpus  (scriptie 20%)")
assert round(cross / corpus * 100) == 20

# --- Samenstelling van de veestapel (§3.2, gefilterd dagcorpus) ---------------
day = clean_daily(rows)
sp = Counter()
for t in day:
    for c, n in parse_cat(t["animals_detail"]).items():
        sp[c] += n
total = sum(sp.values())
ov, ca, bo = sp["Ovine"], sp["Caprine"], sp["Bovine"]
kleinvee = ov + ca
print(f"\nSAMENSTELLING — gefilterd dagcorpus ({len(day):,} tabletten, "
      f"{total:,} geïdentificeerde dieren)")
print(f"  schapen {ov/total*100:.2f}%  geiten {ca/total*100:.2f}%  "
      f"runderen {bo/total*100:.2f}%  overig {sp['Other']/total*100:.2f}%")
print(f"  kleinvee : rund = {kleinvee/bo:.2f} : 1   (scriptie 8,9:1)")
assert round(ov/total*100, 1) == 61.5
assert round(ca/total*100, 1) == 23.5
assert round(bo/total*100, 1) == 9.5
assert round(kleinvee/bo, 1) == 8.9

print("\nOK — alle gecontroleerde kerncijfers kloppen met de scriptie.")
