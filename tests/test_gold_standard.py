"""Gold-standard tests: extraction vs hand-verified tablets.

Every tablet in tests/data/ground_truth.json was translated or checked by
hand; each expected field becomes one test case. Known extractor
shortcomings are marked strict-xfail with a pointer to the issue log, so
they show up as XFAIL instead of silently passing or failing the build —
and the suite fails loudly the day they are actually fixed.
"""

import pytest

from tests.conftest import compare_field, extract_from_row, get_all_persons, get_person

FIELDS_TO_TEST = [
    "transaction_type",
    "source",
    "receiver",
    "commissioner",
    "intermediary",
    "deliverer",
    "total_animals",
    "source_office",
    "receiver_office",
    "month_number",
    "regnal_year",
    "ruler",
    "destination",
    "destination_category",
    "divine_recipients",
]

PERSON_FIELDS = {"source", "receiver", "commissioner", "intermediary", "deliverer"}

# (tablet_id, field) -> reason. See docs/known_issues.md.
KNOWN_FAILURES = {
    ("100191", "total_animals"): "summary line double-count on AAS 213-type layout",
    ("123839", "total_animals"): "damaged count line under-read (OIP 121, 109)",
}


def _cases():
    """One pytest case per (tablet, expected field) in the ground truth."""
    import json
    from pathlib import Path

    gt = json.loads(
        (Path(__file__).parent / "data" / "ground_truth.json").read_text(encoding="utf-8")
    )
    for tablet in gt["tablets"]:
        for field in FIELDS_TO_TEST:
            expected = tablet["expected"].get(field)
            if expected is None:
                continue
            marks = []
            reason = KNOWN_FAILURES.get((tablet["id"], field))
            if reason:
                marks.append(pytest.mark.xfail(reason=reason, strict=True))
            yield pytest.param(
                tablet["id"], field, expected,
                id=f"P{tablet['id']}-{field}",
                marks=marks,
            )


# Cache extractions so each tablet is parsed once, not once per field.
_extracted: dict = {}


def _get_extraction(tablet_id: str, sample_db: dict):
    if tablet_id not in _extracted:
        assert tablet_id in sample_db, (
            f"P{tablet_id} is in the ground truth but not in the sample "
            f"database — rerun scripts/make_sample.py"
        )
        _extracted[tablet_id] = extract_from_row(sample_db[tablet_id])
    return _extracted[tablet_id]


@pytest.mark.parametrize("tablet_id,field,expected", _cases())
def test_gold_field(tablet_id, field, expected, sample_db):
    result = _get_extraction(tablet_id, sample_db)

    if field in PERSON_FIELDS:
        got = get_all_persons(result, field) if isinstance(expected, list) \
            else get_person(result, field)
    else:
        got = getattr(result, field, None)

    ok, msg = compare_field(got, expected)
    assert ok, f"P{tablet_id} {field}: {msg}"
