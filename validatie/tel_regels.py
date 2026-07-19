#!/usr/bin/env python3
"""
tel_regels.py — telt de vaste regels (woordenlijsten en regeltabellen) waarmee
drehem_extract.py de transliteraties leest. Reproduceert de getallen in
scriptie-paragraaf 2.2 ("In totaal telt het script 428 vaste lijstregels ...").

Draaien vanuit deze map:  python3 tel_regels.py
Sluit af met code 0 als alle gecontroleerde getallen kloppen.
"""
import sys
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))  # cdli_data/ op het pad
import drehem_extract as dx

TABELLEN = [
    "OFFICIALS_TO_OFFICE", "OFFICIAL_TITLES", "NAME_VARIANTS", "ANIMAL_TERMS",
    "ANIMAL_QUALIFIERS", "ANIMAL_FALSE_POSITIVE_CONTEXTS", "TRANSACTION_PATTERNS",
    "NUMERAL_MULTIPLIERS", "MONTH_NAMES", "YEAR_NAME_VERBS", "KNOWN_DEITIES",
    "DEIFIED_ROYALS", "EXTRA_DEITY_RECIPIENTS", "SACRED_PLACES",
    "DESTINATION_CATEGORIES", "MEASURE_TERMS", "NON_ANIMAL_LINE_MARKERS",
    "DERIVED_COMMODITY_MARKERS", "CARCASS_MARKERS", "SECTION_HEADER_MARKERS",
    "ADMIN_KEYWORDS",
]

lengtes = {}
print(f"{'tabel':32s} {'aantal':>6}")
print("-" * 40)
totaal = 0
for naam in TABELLEN:
    obj = getattr(dx, naam)
    n = len(obj)
    lengtes[naam] = n
    totaal += n
    print(f"{naam:32s} {n:>6}")
print("-" * 40)
print(f"{'TOTAAL vaste lijstregels':32s} {totaal:>6}")

# kantoorverdeling van de ambtenarenlijst
bureau = Counter(v[0] if isinstance(v, (tuple, list)) else v
                 for v in dx.OFFICIALS_TO_OFFICE.values())
print("\nAmbtenaren per kantoor (C/D/S/X):",
      {k: bureau[k] for k in ("C", "D", "S", "X")})
godennamen = (lengtes["KNOWN_DEITIES"] + lengtes["DEIFIED_ROYALS"]
              + lengtes["EXTRA_DEITY_RECIPIENTS"])
print("Godennamen (KNOWN + DEIFIED_ROYALS + EXTRA):", godennamen)

# --- controles op de getallen die in de scriptie staan ---
assert totaal == 428, f"verwacht 428, kreeg {totaal}"
assert lengtes["OFFICIALS_TO_OFFICE"] == 53
assert dict(bureau) == {"C": 4, "D": 26, "S": 17, "X": 6}, dict(bureau)
assert lengtes["ANIMAL_TERMS"] == 85
assert lengtes["ANIMAL_QUALIFIERS"] == 31
assert lengtes["NUMERAL_MULTIPLIERS"] == 9
assert lengtes["MONTH_NAMES"] == 14
assert godennamen == 51
print("\nOK — alle gecontroleerde getallen kloppen met de scriptie.")
