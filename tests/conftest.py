"""Shared fixtures: the bundled sample dataset and comparison helpers.

All tests run against data/sample/ (committed to the repo), so the suite
works on a fresh clone without the full CDLI database or network access.
"""

import csv
import json
from pathlib import Path

import pytest

from drehem import config, names
from drehem.extract import extract_tablet

HERE = Path(__file__).parent

csv.field_size_limit(10**9)  # transliteration fields exceed the csv default


@pytest.fixture(scope="session", autouse=True)
def _use_sample_dictionary():
    """Pin name normalization to the bundled sample dictionary.

    Without this, results would depend on whether the developer has built
    the full ORACC dictionary locally; parity between the two is verified
    when the sample is generated (scripts/make_sample.py).
    """
    names.use_dictionary(config.SAMPLE_NAME_DICT_JSON)


@pytest.fixture(scope="session")
def sample_db() -> dict:
    """Sample database rows keyed by tablet id."""
    with open(config.SAMPLE_DATABASE_CSV, encoding="utf-8") as f:
        return {row["id_text"]: row for row in csv.DictReader(f)}


@pytest.fixture(scope="session")
def ground_truth() -> dict:
    return json.loads((HERE / "data" / "ground_truth.json").read_text(encoding="utf-8"))


@pytest.fixture(scope="session")
def regression_snapshot() -> dict:
    return json.loads((HERE / "data" / "regression_snapshot.json").read_text(encoding="utf-8"))


def extract_from_row(row: dict):
    """Run the extractor on a database row exactly like process_database does."""
    return extract_tablet(
        row["id_text"],
        row.get("transliteration", "").strip(),
        date_of_origin=row.get("date_of_origin", ""),
    )


# ---------------------------------------------------------------------------
# Field comparison, identical to the original accuracy harness
# ---------------------------------------------------------------------------

def get_person(result, role: str) -> str:
    """First person with the given role, or empty string."""
    for p in result.persons:
        if p.role == role:
            return p.name
    return ""


def get_all_persons(result, role: str) -> list[str]:
    return [p.name for p in result.persons if p.role == role]


def compare_field(got, expected) -> tuple[bool, str]:
    """Compare one extracted field against ground truth.

    Strings compare case-insensitively; lists (divine_recipients,
    multi-person roles) compare order-insensitively.
    """
    if expected is None:
        return True, "skipped"

    if isinstance(expected, list):
        got_list = got if isinstance(got, list) else ([] if not got else [got])

        def norm(lst):
            return sorted(str(x).lower().strip() for x in lst)

        ok = norm(got_list) == norm(expected)
        return ok, "ok" if ok else f"got {got_list!r}, expected {expected!r}"

    if got is None or got == "" or (got == 0 and expected != 0):
        if expected in (None, "", 0):
            return True, "ok"
        return False, f"got empty/None, expected {expected!r}"

    if isinstance(expected, str):
        ok = str(got).strip().lower() == expected.strip().lower()
        return ok, "ok" if ok else f"got {got!r}, expected {expected!r}"

    if isinstance(expected, (int, bool)):
        ok = type(expected)(got) == expected
        return ok, "ok" if ok else f"got {got!r}, expected {expected!r}"

    return got == expected, f"got {got!r}, expected {expected!r}"
