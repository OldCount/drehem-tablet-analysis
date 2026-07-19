#!/usr/bin/env python3
"""Verificatie van de empirische dubbeltellingsfactor (scriptie paragraaf 3.1).

De scriptie noemt twee getallen: binnen gevonden tabletparen een
vermenigvuldigingsfactor van 1,70 tot 1,78, corpusbreed 1,15 a 1,20.
De oorspronkelijke berekening staat beschreven in
statistical_analysis_report.md, sectie 5i; de code zelf is niet bewaard.
Dit script herleidt de cijfers onafhankelijk uit drehem_extracted.csv.

NB: drehem_linked_records.csv (find_linked_records in drehem_extract.py)
documenteert een ander verschijnsel: parallelle boekingen met gelijk
totaal op dezelfde dag. Die paren zijn NIET de bron van de factor.

Definities (voor de voetnoot in de scriptie):

1. Schoon dagtablet: geen samenvattingsregel (szu-nigin), geen
   sza3-bi-ta, 1 tot en met 499 dieren, totaal volledig opgelost.
   Voor de paardetectie bovendien: volledige datum (vorst, jaar,
   maand, dag).

2. Paar: dezelfde genormaliseerde ambtenaarsnaam staat op dezelfde dag
   op het ene tablet als ontvanger en op het andere als bron, en de
   twee totalen lopen minder dan een factor twee uiteen. Die venstereis
   vertaalt de aanname dat de uitgaande boeking een deelverzameling van
   de inkomende is (patroon Tsouparopoulou 2013, 163-165). Door het
   venster ligt de factor per paar tussen 1,5 en 2,0.

3. Factor per paar: (T_A + T_B) / max(T_A, T_B), dus boekingen per
   uniek dier onder de deelverzameling-aanname. Gerapporteerd worden de
   mediaan en het naar dieraantal gewogen gemiddelde over alle paren.

4. Corpusbrede ondergrens: aandeel zekere dieren op tabletten waarvan
   bron- en ontvangerskantoor beide bekend zijn (op hoofdkantoorniveau)
   en verschillen; die boekingen zijn per definitie herboekingen.
   Factor = 1 / (1 - aandeel).
"""

import csv
import statistics
from collections import defaultdict
from pathlib import Path

from drehem import config

BASE = Path(__file__).parent
# Gepubliceerde (mei 2026) extractie: de basis van de scriptiecijfers in §3.1
EXTRACTED = config.THESIS_EXTRACTED_PUBLISHED


def resolved(row):
    try:
        return int(row["total_animals_resolved"])
    except (ValueError, KeyError):
        return None


def certain(row):
    try:
        return int(float(row["total_animals_certain"]))
    except (ValueError, KeyError):
        return 0


def names(field):
    return [n.strip().lower() for n in (field or "").split(";") if n.strip()]


def main_office(office):
    """Kantoorcode terugbrengen tot hoofdkantoor (Disbursal-Tummal -> Disbursal)."""
    return office.split("-")[0] if office else ""


def load_rows():
    with open(EXTRACTED, encoding="utf-8") as f:
        return list(csv.DictReader(f))


def verified_pairs(rows):
    """De twee filologisch geverifieerde paren van Tsouparopoulou (2013, 163-165)."""
    by_id = {r["tablet_id"]: r for r in rows}
    print("1. Geverifieerde paren (Tsouparopoulou 2013)")
    for receipt, expenditure in (("100978", "103721"), ("108787", "115499")):
        a, b = by_id[receipt], by_id[expenditure]
        ta, tb = resolved(a), resolved(b)
        print(f"   P{receipt} ({ta}) + P{expenditure} ({tb}): "
              f"factor ({ta}+{tb})/{ta} = {(ta + tb) / ta:.2f}")


def chain_pairs(rows, ratio_min=0.5):
    """Geautomatiseerde paardetectie op schone, volledig gedateerde dagtabletten."""
    clean = [r for r in rows
             if r["has_summary_line"] != "1" and r["has_sza3_bi_ta"] != "1"
             and resolved(r) is not None and 0 < resolved(r) < 500
             and r["ruler"] and r["regnal_year"] and r["month_number"] and r["day"]]

    rcv_idx, src_idx = defaultdict(list), defaultdict(list)
    for r in clean:
        date = (r["ruler"], r["regnal_year"], r["month_number"], r["day"])
        for n in names(r["receiver_normalized"]):
            rcv_idx[(date, n)].append(r)
        for n in names(r["source_normalized"]):
            src_idx[(date, n)].append(r)

    pairs, seen = [], set()
    for key in rcv_idx:
        if key not in src_idx:
            continue
        for a in rcv_idx[key]:
            for b in src_idx[key]:
                if a["tablet_id"] == b["tablet_id"]:
                    continue
                pid = (key, a["tablet_id"], b["tablet_id"])
                if pid in seen:
                    continue
                seen.add(pid)
                pairs.append((key, a, b))

    print(f"\n2. Paardetectie ({len(clean)} schone dagtabletten met volledige datum)")
    print(f"   alle rolkruisende paren (zelfde dag, zelfde ambtenaar): {len(pairs)}")
    book = sum(resolved(a) + resolved(b) for _, a, b in pairs)
    uniq = sum(max(resolved(a), resolved(b)) for _, a, b in pairs)
    print(f"   zonder venstereis: gewogen factor {book / uniq:.2f}")

    good = [(k, a, b) for k, a, b in pairs
            if min(resolved(a), resolved(b)) / max(resolved(a), resolved(b)) >= ratio_min]
    factors = [(resolved(a) + resolved(b)) / max(resolved(a), resolved(b))
               for _, a, b in good]
    book = sum(resolved(a) + resolved(b) for _, a, b in good)
    uniq = sum(max(resolved(a), resolved(b)) for _, a, b in good)
    print(f"   met venstereis (verhouding >= {ratio_min}): {len(good)} paren")
    print(f"   mediaan {statistics.median(factors):.2f}, "
          f"gewogen gemiddelde {book / uniq:.2f}")

    # Gevoeligheid van de venstergrens
    for thr in (0.4, 0.6):
        g = [(k, a, b) for k, a, b in pairs
             if min(resolved(a), resolved(b)) / max(resolved(a), resolved(b)) >= thr]
        fs = [(resolved(a) + resolved(b)) / max(resolved(a), resolved(b))
              for _, a, b in g]
        bk = sum(resolved(a) + resolved(b) for _, a, b in g)
        un = sum(max(resolved(a), resolved(b)) for _, a, b in g)
        print(f"   gevoeligheid, grens {thr}: n={len(g)}, "
              f"mediaan {statistics.median(fs):.2f}, gewogen {bk / un:.2f}")

    # Strikt meetbare corpusbrede ondergrens uit overlevende paren
    dup = defaultdict(int)
    for _, a, b in pairs:
        tid = b["tablet_id"]
        dup[tid] = max(dup[tid], min(resolved(a), resolved(b)))
    d = sum(dup.values())
    n = sum(resolved(r) for r in clean)
    print(f"   corpusbreed strikt meetbaar uit paren: dubbele massa {d}, "
          f"factor {n / (n - d):.2f} (gedateerd dagcorpus, {n} dieren)")


def corpus_wide(rows):
    """Corpusbrede ondergrens uit het aandeel zuivere kantooroverdrachten."""
    n = sum(certain(r) for r in rows)
    cross = sum(certain(r) for r in rows
                if main_office(r["source_office"]) and main_office(r["receiver_office"])
                and main_office(r["source_office"]) != main_office(r["receiver_office"]))
    both = sum(certain(r) for r in rows
               if main_office(r["source_office"]) and main_office(r["receiver_office"]))
    print(f"\n3. Corpusbrede ondergrens ({n} zekere dieren)")
    print(f"   zuivere kantooroverdracht (verschillende hoofdkantoren): "
          f"{cross} ({100 * cross / n:.1f}%), factor {1 / (1 - cross / n):.2f}")
    print(f"   met boekingen binnen een kantoor erbij: "
          f"{both} ({100 * both / n:.1f}%), factor {1 / (1 - both / n):.2f}")


if __name__ == "__main__":
    rows = load_rows()
    verified_pairs(rows)
    chain_pairs(rows)
    corpus_wide(rows)
