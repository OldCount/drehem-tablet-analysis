"""Relational storage for the extracted records: schema, validation, load.

Design notes
------------
- SQLite via the standard library, but the schema is plain portable SQL
  (TEXT/INTEGER/REAL, no SQLite-specific types), so pointing this at
  PostgreSQL later is a driver swap, not a redesign.
- Loading is idempotent: the schema is dropped and rebuilt every load.
- Validation is explicit and nothing disappears silently:
  * hard failures (missing or duplicate tablet id) keep the row out of
    `tablets` and record it in `quarantine` with the full raw row;
  * soft failures (impossible month/day, unknown ruler, regnal year
    beyond the ruler's reign) NULL the offending field in `tablets`
    and record field, value and reason in `quarantine`.
"""

import csv
import json
import logging
import sqlite3
from pathlib import Path

from drehem import config

logger = logging.getLogger(__name__)

csv.field_size_limit(10**9)

SCHEMA = """
CREATE TABLE tablets (
    tablet_id           TEXT PRIMARY KEY,
    designation         TEXT,
    ruler               TEXT,
    regnal_year         INTEGER,
    month_number        INTEGER,
    month_span          INTEGER,
    day                 INTEGER,
    transaction_type    TEXT,
    destination         TEXT,
    destination_category TEXT,
    total_animals       INTEGER NOT NULL DEFAULT 0,
    total_animals_certain   INTEGER,
    total_animals_uncertain INTEGER,
    -- offices describe the transaction sides and drive the thesis
    -- analyses, so they live at tablet level (person titles stay in
    -- the CSV: they are attested for only part of the persons)
    source_office       TEXT,
    receiver_office     TEXT,
    month_name          TEXT,
    year_name           TEXT,
    has_transliteration INTEGER NOT NULL,
    extraction_score    TEXT,
    preservation_score  REAL
);

-- one row per person mention, in tablet order within each role
CREATE TABLE tablet_persons (
    tablet_id       TEXT NOT NULL REFERENCES tablets(tablet_id),
    role            TEXT NOT NULL,   -- source/receiver/intermediary/commissioner
    position        INTEGER NOT NULL,
    name            TEXT NOT NULL,
    normalized_name TEXT,
    PRIMARY KEY (tablet_id, role, position)
);

-- one row per animal line item, e.g. 7 x u8-u2-szu-gid2
CREATE TABLE animal_entries (
    tablet_id  TEXT NOT NULL REFERENCES tablets(tablet_id),
    seq        INTEGER NOT NULL,
    animal     TEXT NOT NULL,
    count      INTEGER NOT NULL,
    is_imputed INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (tablet_id, seq)
);

-- per-deity animal allocation (offering vs provision regimes)
CREATE TABLE deity_allocations (
    tablet_id        TEXT NOT NULL REFERENCES tablets(tablet_id),
    deity            TEXT NOT NULL,
    animals          INTEGER NOT NULL DEFAULT 0,
    animals_certain  INTEGER NOT NULL DEFAULT 0,
    offerings        INTEGER NOT NULL DEFAULT 0,
    provisions       INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (tablet_id, deity)
);

-- same-day same-quantity pairs across offices (double-booking analysis)
CREATE TABLE linked_records (
    tablet_a        TEXT NOT NULL,
    tablet_b        TEXT NOT NULL,
    ruler           TEXT,
    regnal_year     INTEGER,
    month           INTEGER,
    day             INTEGER,
    total_animals   INTEGER,
    anchors_matched TEXT,
    match_strength  INTEGER,
    PRIMARY KEY (tablet_a, tablet_b)
);

-- everything the validators rejected, with the reason; never dropped
CREATE TABLE quarantine (
    tablet_id TEXT,
    field     TEXT,      -- NULL for whole-row failures
    value     TEXT,
    reason    TEXT NOT NULL
);

CREATE INDEX idx_tablets_date ON tablets(ruler, regnal_year, month_number);
CREATE INDEX idx_persons_name ON tablet_persons(name);
CREATE INDEX idx_deity ON deity_allocations(deity);
"""

# ---------------------------------------------------------------------------
# Validation rules
# ---------------------------------------------------------------------------

# Reign lengths per Ur III ruler (regnal years). Month 13 is the diri
# intercalary month and therefore valid.
REIGN_YEARS = {
    "Ur-Namma": 18,
    "Šulgi": 48,
    "Amar-Suen": 9,
    "Šū-Suen": 9,
    "Ibbi-Suen": 24,
}
MAX_MONTH = 13
MAX_DAY = 30


def _to_int(value: str):
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def validate_row(row: dict) -> tuple[dict, list[tuple[str, str, str]]]:
    """Validate one extracted-CSV row.

    Returns (cleaned_fields, problems) where problems is a list of
    (field, value, reason). Offending fields come back as None so the
    caller can still load the rest of the row.
    """
    problems = []
    clean = {}

    ruler = (row.get("ruler") or "").strip()
    if ruler and ruler not in REIGN_YEARS:
        problems.append(("ruler", ruler, "unknown ruler label"))
        ruler = None
    clean["ruler"] = ruler or None

    year = _to_int(row.get("regnal_year"))
    if year is not None and clean["ruler"]:
        max_year = REIGN_YEARS[clean["ruler"]]
        if not (1 <= year <= max_year):
            problems.append(("regnal_year", str(year),
                             f"outside reign of {clean['ruler']} (1-{max_year})"))
            year = None
    clean["regnal_year"] = year

    month = _to_int(row.get("month_number"))
    if month is not None and not (1 <= month <= MAX_MONTH):
        problems.append(("month_number", str(month),
                         f"impossible month (1-{MAX_MONTH}, 13 = diri)"))
        month = None
    clean["month_number"] = month

    day = _to_int(row.get("day"))
    if day is not None and not (1 <= day <= MAX_DAY):
        problems.append(("day", str(day), f"impossible day (1-{MAX_DAY})"))
        day = None
    clean["day"] = day

    total = _to_int(row.get("total_animals"))
    if total is not None and total < 0:
        problems.append(("total_animals", str(total), "negative animal count"))
        total = None
    clean["total_animals"] = total or 0

    return clean, problems


# ---------------------------------------------------------------------------
# Parsers for the composite CSV fields
# ---------------------------------------------------------------------------

def parse_count_pairs(field: str) -> list[tuple[str, int, bool]]:
    """Parse '2×{d}en-lil2; 1×{d}utu' or '7×udu-niga, 1×[imp:3]×...' style
    fields into (label, count, is_imputed) tuples."""
    out = []
    if not field:
        return out
    for sep in ("; ", ", "):
        if sep in field:
            parts = field.split(sep)
            break
    else:
        parts = [field]
    for part in parts:
        if "×" not in part:
            continue
        head, _, label = part.partition("×")
        imputed = head.startswith("[imp:")
        if imputed:
            head = head[5:].rstrip("]")
        try:
            count = int(head)
        except ValueError:
            continue
        out.append((label.strip(), count, imputed))
    return out


def _split_multi(field: str) -> list[str]:
    return [p.strip() for p in field.split(";") if p.strip()] if field else []


# ---------------------------------------------------------------------------
# Load
# ---------------------------------------------------------------------------

PERSON_ROLES = ["source", "receiver", "intermediary", "commissioner"]


def load(extracted_csv: Path, linked_csv: Path, db_path: Path) -> dict:
    """Build the database from the extraction outputs. Returns counters."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    if db_path.exists():
        db_path.unlink()

    conn = sqlite3.connect(db_path)
    conn.executescript(SCHEMA)

    counts = {"rows_in": 0, "tablets": 0, "hard_quarantined": 0,
              "field_flags": 0, "persons": 0, "animal_entries": 0,
              "deity_allocations": 0, "linked_records": 0}
    seen_ids = set()

    with open(extracted_csv, encoding="utf-8") as f:
        for row in csv.DictReader(f):
            counts["rows_in"] += 1
            tid = (row.get("tablet_id") or "").strip()

            if not tid:
                conn.execute("INSERT INTO quarantine VALUES (NULL, NULL, ?, ?)",
                             (json.dumps(row)[:2000], "missing tablet_id"))
                counts["hard_quarantined"] += 1
                continue
            if tid in seen_ids:
                conn.execute("INSERT INTO quarantine VALUES (?, NULL, ?, ?)",
                             (tid, json.dumps(row)[:2000], "duplicate tablet_id"))
                counts["hard_quarantined"] += 1
                continue
            seen_ids.add(tid)

            clean, problems = validate_row(row)
            for field_name, value, reason in problems:
                conn.execute("INSERT INTO quarantine VALUES (?, ?, ?, ?)",
                             (tid, field_name, value, reason))
                counts["field_flags"] += 1

            conn.execute(
                """INSERT INTO tablets VALUES
                   (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (tid, row.get("designation"),
                 clean["ruler"], clean["regnal_year"], clean["month_number"],
                 _to_int(row.get("month_span")), clean["day"],
                 row.get("transaction_type") or None,
                 row.get("destination") or None,
                 row.get("destination_category") or None,
                 clean["total_animals"],
                 _to_int(row.get("total_animals_certain")),
                 _to_int(row.get("total_animals_uncertain")),
                 row.get("source_office") or None,
                 row.get("receiver_office") or None,
                 row.get("month_name") or None,
                 row.get("year_name") or None,
                 1 if row.get("has_transliteration") == "1" else 0,
                 row.get("extraction_score") or None,
                 float(row["preservation_score"]) if row.get("preservation_score") else None),
            )
            counts["tablets"] += 1

            for role in PERSON_ROLES:
                names = _split_multi(row.get(role, ""))
                normalized = _split_multi(row.get(f"{role}_normalized", ""))
                for pos, name in enumerate(names):
                    norm = normalized[pos] if pos < len(normalized) else None
                    conn.execute("INSERT INTO tablet_persons VALUES (?,?,?,?,?)",
                                 (tid, role, pos, name, norm))
                    counts["persons"] += 1

            for seq, (animal, count, imputed) in enumerate(
                    parse_count_pairs(row.get("animals_detail", ""))):
                conn.execute("INSERT INTO animal_entries VALUES (?,?,?,?,?)",
                             (tid, seq, animal, count, 1 if imputed else 0))
                counts["animal_entries"] += 1

            deity_fields = {
                "animals": parse_count_pairs(row.get("deity_animals", "")),
                "animals_certain": parse_count_pairs(row.get("deity_animals_certain", "")),
                "offerings": parse_count_pairs(row.get("deity_offerings", "")),
                "provisions": parse_count_pairs(row.get("deity_provisions", "")),
            }
            per_deity: dict[str, dict] = {}
            for col, pairs in deity_fields.items():
                for deity, count, _ in pairs:
                    per_deity.setdefault(deity, {})[col] = count
            for deity, vals in per_deity.items():
                conn.execute("INSERT INTO deity_allocations VALUES (?,?,?,?,?,?)",
                             (tid, deity,
                              vals.get("animals", 0), vals.get("animals_certain", 0),
                              vals.get("offerings", 0), vals.get("provisions", 0)))
                counts["deity_allocations"] += 1

    if linked_csv.exists():
        with open(linked_csv, encoding="utf-8") as f:
            for row in csv.DictReader(f):
                conn.execute(
                    "INSERT OR IGNORE INTO linked_records VALUES (?,?,?,?,?,?,?,?,?)",
                    (row["tablet_a"], row["tablet_b"], row.get("ruler"),
                     _to_int(row.get("regnal_year")), _to_int(row.get("month")),
                     _to_int(row.get("day")), _to_int(row.get("total_animals")),
                     row.get("anchors_matched"), _to_int(row.get("match_strength"))),
                )
                counts["linked_records"] += 1

    conn.commit()
    conn.close()

    logger.info("Loaded %d/%d tablets into %s", counts["tablets"], counts["rows_in"], db_path)
    if counts["hard_quarantined"]:
        logger.warning("%d rows quarantined whole (missing/duplicate id)",
                       counts["hard_quarantined"])
    if counts["field_flags"]:
        logger.warning("%d field values quarantined (see quarantine table)",
                       counts["field_flags"])
    return counts


# ---------------------------------------------------------------------------
# Stats report
# ---------------------------------------------------------------------------

def stats(db_path: Path) -> None:
    """Print a dataset-health report from a loaded database."""
    conn = sqlite3.connect(db_path)
    q = conn.execute

    def one(sql):
        return q(sql).fetchone()[0]

    print(f"Dataset health report — {db_path}")
    print("=" * 64)

    n = one("SELECT COUNT(*) FROM tablets")
    with_tr = one("SELECT COUNT(*) FROM tablets WHERE has_transliteration = 1")
    print(f"\nTablets loaded          : {n:,}")
    print(f"  with transliteration  : {with_tr:,} ({with_tr / n:.1%})")

    print("\nExtraction quality (parse success):")
    for score, cnt in q("""SELECT COALESCE(extraction_score,'?'), COUNT(*)
                           FROM tablets GROUP BY 1 ORDER BY 2 DESC"""):
        print(f"  {score:<8} {cnt:>7,}  ({cnt / n:.1%})")

    hard = one("SELECT COUNT(*) FROM quarantine WHERE field IS NULL")
    soft = one("SELECT COUNT(*) FROM quarantine WHERE field IS NOT NULL")
    print(f"\nQuarantine              : {hard} whole rows, {soft} field values")
    for field_name, reason, cnt in q("""SELECT field, reason, COUNT(*) FROM quarantine
                                        GROUP BY field, reason ORDER BY 3 DESC"""):
        print(f"  {field_name or '(row)':<14} {cnt:>5}  {reason}")

    print("\nCoverage per ruler (dated tablets):")
    for ruler, cnt, y0, y1 in q("""SELECT ruler, COUNT(*), MIN(regnal_year), MAX(regnal_year)
                                   FROM tablets WHERE ruler IS NOT NULL
                                   GROUP BY ruler ORDER BY 2 DESC"""):
        print(f"  {ruler:<12} {cnt:>7,}   years {y0}-{y1}")
    undated = one("SELECT COUNT(*) FROM tablets WHERE ruler IS NULL OR regnal_year IS NULL")
    print(f"  {'(undated)':<12} {undated:>7,}")

    print("\nRecord tables:")
    for table in ("tablet_persons", "animal_entries", "deity_allocations", "linked_records"):
        print(f"  {table:<18} {one(f'SELECT COUNT(*) FROM {table}'):>8,}")

    conn.close()
