#!/usr/bin/env python3
"""Build the bundled sample dataset in data/sample/.

Selects a deterministic subset of the full CDLI database and filters the
ORACC name dictionary down to what those tablets need, so tests and
`drehem run-all --sample` work on a fresh clone without the 14 MB
database or any network access.

Selection:
- every ground-truth tablet from tests/data/ground_truth.json
- the first 50 regression-snapshot tablets (sorted by id), plus the two
  snapshot entries with documented drift, so the regression tests keep
  covering them

Rerun after changing the ground truth or the snapshot:

    python scripts/make_sample.py
"""

import csv
import json
import sys

from drehem import config
from drehem.extract import strip_atf_damage

csv.field_size_limit(10**9)

REGRESSION_SUBSET_SIZE = 50
# Snapshot entries whose totals moved after the ša3-bi-ta correction;
# kept in the sample so tests/test_regression.py can document the drift.
KNOWN_DRIFT_IDS = {"103256", "101452"}


def select_ids() -> set[str]:
    gt = json.loads((config._REPO_ROOT / "tests/data/ground_truth.json").read_text(encoding="utf-8"))
    gold_ids = {t["id"] for t in gt["tablets"]}

    snap = json.loads((config._REPO_ROOT / "tests/data/regression_snapshot.json").read_text(encoding="utf-8"))
    regression_ids = set(sorted(snap["tablets"])[:REGRESSION_SUBSET_SIZE]) | KNOWN_DRIFT_IDS

    return gold_ids | regression_ids


def write_sample_database(ids: set[str]) -> list[str]:
    """Copy the selected rows verbatim; returns their transliterations."""
    transliterations = []
    config.SAMPLE_DATABASE_CSV.parent.mkdir(parents=True, exist_ok=True)
    with open(config.DATABASE_CSV, encoding="utf-8") as infile, \
         open(config.SAMPLE_DATABASE_CSV, "w", encoding="utf-8", newline="") as outfile:
        reader = csv.DictReader(infile)
        writer = csv.DictWriter(outfile, fieldnames=reader.fieldnames)
        writer.writeheader()
        found = set()
        for row in reader:
            if row["id_text"] in ids:
                writer.writerow(row)
                found.add(row["id_text"])
                transliterations.append(row.get("transliteration", ""))
    missing = ids - found
    if missing:
        sys.exit(f"ERROR: {len(missing)} selected tablets not in database: {sorted(missing)[:5]}")
    return transliterations


def write_sample_dictionary(transliterations: list[str]) -> tuple[int, int]:
    """Keep dictionary entries that can match the sample texts.

    Every name the extractor looks up is a token from the transliteration
    (damage markers stripped), so substring matching against the cleaned
    corpus catches all lookups. Deity (DN) entries are always kept: they
    extend the deity list in extract._extended_deities().
    """
    full = json.loads(config.NAME_DICT_JSON.read_text(encoding="utf-8"))
    corpus = "\n".join(transliterations)
    corpus += "\n" + strip_atf_damage(corpus)

    sample = {
        key: entry
        for key, entry in full.items()
        if entry.get("pos") == "DN" or key in corpus
    }
    config.SAMPLE_NAME_DICT_JSON.write_text(
        json.dumps(sample, ensure_ascii=False, indent=1), encoding="utf-8"
    )
    return len(full), len(sample)


def main() -> None:
    ids = select_ids()
    transliterations = write_sample_database(ids)
    n_full, n_sample = write_sample_dictionary(transliterations)
    print(f"Sample database  : {len(transliterations)} tablets -> {config.SAMPLE_DATABASE_CSV}")
    print(f"Sample dictionary: {n_sample} of {n_full} entries -> {config.SAMPLE_NAME_DICT_JSON}")


if __name__ == "__main__":
    main()
