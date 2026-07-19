"""Regression tests: extraction vs a frozen snapshot of high-confidence
tablets.

The snapshot (tests/data/regression_snapshot.json) pins seven key fields
for 200 corpus tablets; the sample database bundles 52 of them so the
check runs on a fresh clone. Any unexplained change in these fields is a
silent behavior change and must fail the build.
"""

import pytest

from tests.conftest import extract_from_row, get_person

SNAPSHOT_FIELDS = ["transaction_type", "source", "receiver",
                   "total_animals", "source_office", "receiver_office"]

# Documented drift: the ša3-bi-ta correction (June 2026) legitimately
# changed these totals after the snapshot was taken. Strict xfail keeps
# them visible; regenerating the snapshot would hide the history.
KNOWN_DRIFT = {
    ("103256", "total_animals"): "sza3-bi-ta correction: was 294, now 232",
    ("101452", "total_animals"): "sza3-bi-ta correction: was 44, now 26",
}


def _cases():
    import json
    from csv import DictReader, field_size_limit
    from pathlib import Path

    from drehem import config

    field_size_limit(10**9)
    snap = json.loads(
        (Path(__file__).parent / "data" / "regression_snapshot.json").read_text(encoding="utf-8")
    )["tablets"]
    with open(config.SAMPLE_DATABASE_CSV, encoding="utf-8") as f:
        sample_ids = {row["id_text"] for row in DictReader(f)}

    covered = sorted(set(snap) & sample_ids)
    assert len(covered) >= 40, "sample database no longer covers the regression snapshot"

    for tid in covered:
        for field in SNAPSHOT_FIELDS:
            marks = []
            reason = KNOWN_DRIFT.get((tid, field))
            if reason:
                marks.append(pytest.mark.xfail(reason=reason, strict=True))
            yield pytest.param(tid, field, snap[tid][field],
                               id=f"P{tid}-{field}", marks=marks)


_extracted: dict = {}


@pytest.mark.parametrize("tablet_id,field,expected", _cases())
def test_matches_snapshot(tablet_id, field, expected, sample_db):
    if tablet_id not in _extracted:
        _extracted[tablet_id] = extract_from_row(sample_db[tablet_id])
    result = _extracted[tablet_id]

    if field in ("source", "receiver"):
        got = get_person(result, field)
    else:
        got = getattr(result, field)

    assert got == expected, f"P{tablet_id} {field}: was {expected!r}, now {got!r}"
