"""Unit tests for the ATF parsing primitives.

These pin the validated thesis behavior of the low-level helpers on
known-tricky transliteration input; the tablet-level behavior is covered
by the gold-standard and regression suites.
"""

from drehem.extract import (
    _sum_numerals,
    extract_content_lines,
    extract_date,
    extract_transaction_type,
    has_damage,
    is_summary_line,
    parse_date_of_origin,
    parse_numeral,
    strip_atf_damage,
)

# A complete, well-formed tablet (based on the AAS 213 pattern):
# 1 grain-fed sheep, from Abba-saga, Intaea took in charge.
SIMPLE_TABLET = """&P100189 = AAS 213
#atf: lang sux
@tablet
@obverse
1. 1(disz) udu niga
2. ki ab-ba-sa6-ga-ta
@reverse
1. in-ta-e3-a
2. i3-dab5
$ blank space
3. iti ezem-me-ki-gal2
4. mu en-unu6-gal {d}inanna ba-hun
"""


class TestNumerals:
    def test_single_units(self):
        assert parse_numeral("1(disz)") == 1
        assert parse_numeral("5(disz)") == 5

    def test_tens_and_sixties(self):
        # Sexagesimal system: u = 10, gesz2 = 60
        assert parse_numeral("2(u)") == 20
        assert parse_numeral("1(gesz2)") == 60

    def test_compound_number(self):
        # 1(gesz2) 2(u) 3(disz) = 60 + 20 + 3
        assert _sum_numerals("1(gesz2) 2(u) 3(disz)") == 83


class TestDamageHandling:
    def test_strips_hash_damage_markers(self):
        assert strip_atf_damage("lu2#-dingir#-ra") == "lu2-dingir-ra"

    def test_strips_restoration_brackets(self):
        assert strip_atf_damage("[1(disz)] udu niga") == "1(disz) udu niga"

    def test_strips_scribal_correction_marks(self):
        assert strip_atf_damage("ur-{d}ba-ba6!") == "ur-{d}ba-ba6"

    def test_has_damage_detection(self):
        assert has_damage("udu# hi-a")
        assert not has_damage("udu hi-a")


class TestContentLines:
    def test_drops_atf_structure_keeps_content(self):
        lines = extract_content_lines(SIMPLE_TABLET)
        assert lines == [
            "1(disz) udu niga",
            "ki ab-ba-sa6-ga-ta",
            "in-ta-e3-a",
            "i3-dab5",
            "iti ezem-me-ki-gal2",
            "mu en-unu6-gal {d}inanna ba-hun",
        ]


class TestTransactionType:
    def test_i3_dab5_is_transfer(self):
        lines = extract_content_lines(SIMPLE_TABLET)
        assert extract_transaction_type(lines, SIMPLE_TABLET) == "transfer"

    def test_ba_zi_is_expenditure(self):
        lines = ["1(disz) udu", "zi-ga", "ba-zi"]
        assert extract_transaction_type(lines) == "expenditure"


class TestDates:
    def test_extract_month_and_year_name(self):
        lines = extract_content_lines(SIMPLE_TABLET)
        month, day, year = extract_date(lines)
        assert month == "ezem-me-ki-gal2"
        assert year == "mu en-unu6-gal {d}inanna ba-hun"

    def test_parse_date_of_origin(self):
        assert parse_date_of_origin("Amar-Suen.05.10.21") == ("Amar-Suen", 5, 10)
        assert parse_date_of_origin("Shulgi.44.02.00") == ("Shulgi", 44, 2)


class TestSummaryLines:
    def test_szunigin_is_summary(self):
        assert is_summary_line("szu-nigin2 2(u) udu")

    def test_plain_animal_line_is_not_summary(self):
        assert not is_summary_line("1(disz) udu niga")
