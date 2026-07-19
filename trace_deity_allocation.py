#!/usr/bin/env python3
"""Per-regel verantwoording van de godheid-dierentoeschrijving.

Gebruik:  python3 trace_deity_allocation.py P115914 [P103298 ...]

Toont per inhoudsregel hoe extract_deity_animal_allocations de regel
classificeert (toeschrijving, neutraal, reset, zelfstandig) en sluit af
met de toegeschreven totalen. Bedoeld om steekproeven filologisch te
controleren tegen het tablet zelf.
"""
import csv
import sys
from pathlib import Path

from drehem_extract import (
    extract_content_lines, extract_deity_animal_allocations, extract_persons,
)


def trace_tablet(tablet_id: str, transliteration: str) -> None:
    lines = extract_content_lines(transliteration)
    persons = extract_persons(lines)
    trace: list = []
    total, certain, places = extract_deity_animal_allocations(lines, persons, trace=trace)

    print(f"\n===== P{tablet_id} =====")
    noted = {c: a for c, a in trace}
    seen: dict[str, int] = {}
    for c, a in trace:
        # meerdere notities per identieke regel achter elkaar tonen
        pass
    i = 0
    for line in lines:
        from drehem_extract import strip_atf_damage
        cleaned = strip_atf_damage(line).strip()
        actions = [a for c, a in trace if c == cleaned]
        idx = seen.get(cleaned, 0)
        action = actions[idx] if idx < len(actions) else (actions[-1] if actions else "")
        seen[cleaned] = idx + 1
        print(f"  {line[:58]:58s} | {action}")
    print("  -- godheden (totaal):", dict(sorted(total.items(), key=lambda kv: -kv[1])))
    print("  -- godheden (zeker): ", dict(sorted(certain.items(), key=lambda kv: -kv[1])))
    print("  -- plaatsen:         ", dict(sorted(places.items(), key=lambda kv: -kv[1])))


def main() -> None:
    wanted = {t.lstrip("P") for t in sys.argv[1:]}
    if not wanted:
        print(__doc__)
        sys.exit(1)
    found = set()
    with open(Path(__file__).parent / "drehem_database.csv", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            tid = row.get("id_text", "")
            if tid in wanted:
                trace_tablet(tid, row.get("transliteration", ""))
                found.add(tid)
            if found == wanted:
                break
    for missing in wanted - found:
        print(f"P{missing}: niet gevonden in drehem_database.csv")


if __name__ == "__main__":
    main()
