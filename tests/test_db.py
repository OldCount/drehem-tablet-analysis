"""Tests for the database layer: validation rules, composite-field
parsing, and a full load of the sample extraction."""

import sqlite3

from drehem import config, db
from drehem.extract import find_linked_records, process_database


class TestValidateRow:
    def test_clean_row_passes(self):
        clean, problems = db.validate_row({
            "ruler": "Amar-Suen", "regnal_year": "5",
            "month_number": "13", "day": "30", "total_animals": "12",
        })
        assert problems == []
        assert clean["regnal_year"] == 5
        assert clean["month_number"] == 13  # diri intercalary month is valid

    def test_impossible_month_is_flagged_and_nulled(self):
        clean, problems = db.validate_row({"month_number": "26"})
        assert clean["month_number"] is None
        assert [(p[0], p[1]) for p in problems] == [("month_number", "26")]

    def test_junk_ruler_label(self):
        clean, problems = db.validate_row({"ruler": "00"})
        assert clean["ruler"] is None
        assert problems[0][0] == "ruler"

    def test_regnal_year_beyond_reign(self):
        # Amar-Suen reigned 9 years; year 10 must be quarantined
        clean, problems = db.validate_row({"ruler": "Amar-Suen", "regnal_year": "10"})
        assert clean["ruler"] == "Amar-Suen"
        assert clean["regnal_year"] is None
        assert problems[0][0] == "regnal_year"


class TestParseCountPairs:
    def test_deity_pairs(self):
        assert db.parse_count_pairs("2×{d}en-lil2; 1×{d}utu") == [
            ("{d}en-lil2", 2, False), ("{d}utu", 1, False)]

    def test_animal_detail_with_imputation(self):
        assert db.parse_count_pairs("1×amar, [imp:7]×udu-niga") == [
            ("amar", 1, False), ("udu-niga", 7, True)]

    def test_empty(self):
        assert db.parse_count_pairs("") == []


class TestLoad:
    def test_load_sample(self, tmp_path):
        extracted = tmp_path / "extracted.csv"
        linked = tmp_path / "linked.csv"
        db_path = tmp_path / "test.db"

        process_database(input_path=config.SAMPLE_DATABASE_CSV, output_path=extracted)
        find_linked_records(extracted_path=extracted, output_path=linked)
        counts = db.load(extracted, linked, db_path)

        assert counts["rows_in"] == 69
        assert counts["tablets"] == 69, "no row may be dropped"
        assert counts["hard_quarantined"] == 0
        # P101452 carries ruler '00' in the CDLI catalogue; the validator
        # must flag it (and NULL the field) rather than pass it through
        assert counts["field_flags"] == 1
        assert counts["persons"] > 100
        assert counts["animal_entries"] > 100

        conn = sqlite3.connect(db_path)
        # spot check one gold tablet end to end (P100189 / AAS 213:
        # receipt of 3 animals, Lu-dingira -> Ur-nigar, per ground truth)
        row = conn.execute(
            "SELECT transaction_type, total_animals, source_office "
            "FROM tablets WHERE tablet_id='100189'"
        ).fetchone()
        assert row == ("receipt", 3, "Disbursal-NakabtumB")
        persons = dict(conn.execute(
            "SELECT role, name FROM tablet_persons WHERE tablet_id='100189'"
        ).fetchall())
        assert persons["source"] == "lu2-dingir-ra"
        assert persons["receiver"] == "ur-nigar{gar}"
        conn.close()

    def test_bad_rows_are_quarantined_not_dropped(self, tmp_path):
        bad_csv = tmp_path / "bad.csv"
        bad_csv.write_text(
            "tablet_id,designation,ruler,regnal_year,month_number,day,"
            "total_animals,has_transliteration\n"
            "111111,Test 1,Amar-Suen,10,26,31,5,1\n"      # 3 field problems
            "111111,Test dup,Šulgi,4,2,3,1,1\n"           # duplicate id
            ",Test noid,Šulgi,4,2,3,1,1\n",               # missing id
            encoding="utf-8",
        )
        db_path = tmp_path / "test.db"
        counts = db.load(bad_csv, tmp_path / "nolinked.csv", db_path)

        assert counts["tablets"] == 1
        assert counts["hard_quarantined"] == 2
        assert counts["field_flags"] == 3

        conn = sqlite3.connect(db_path)
        reasons = {r[0] for r in conn.execute("SELECT reason FROM quarantine")}
        assert "duplicate tablet_id" in reasons
        assert "missing tablet_id" in reasons
        # the surviving row keeps its identity, offending fields are NULL
        row = conn.execute("SELECT regnal_year, month_number, day FROM tablets "
                           "WHERE tablet_id='111111'").fetchone()
        assert row == (None, None, None)
        conn.close()
