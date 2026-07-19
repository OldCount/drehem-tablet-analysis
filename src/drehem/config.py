"""Central configuration: every path and external endpoint in one place.

The pipeline reads and writes everything under DATA_DIR, which defaults to
the ``data/`` directory of the repository checkout. Set the DREHEM_DATA_DIR
environment variable to point somewhere else (e.g. a shared drive or a
container volume).
"""

import os
from pathlib import Path

# Repository root, assuming the package runs from a source checkout
# (src/drehem/config.py -> three levels up). For a non-editable install
# there is no repo root; set DREHEM_DATA_DIR explicitly in that case.
_REPO_ROOT = Path(__file__).resolve().parents[2]

DATA_DIR = Path(os.environ.get("DREHEM_DATA_DIR", _REPO_ROOT / "data"))
WEB_DIR = _REPO_ROOT / "web"
DOCS_DIR = _REPO_ROOT / "docs"

# ── Pipeline inputs ────────────────────────────────────────────────────────
# Raw CDLI catalogue + transliterations (one row per tablet).
DATABASE_CSV = DATA_DIR / "drehem_database.csv"
# Bundled sample of the above, small enough to commit; used by tests
# and by `--sample` pipeline runs.
SAMPLE_DATABASE_CSV = DATA_DIR / "sample" / "drehem_database_sample.csv"
# Name dictionary filtered down to the sample tablets, so `--sample`
# runs produce normalized names without the ORACC download.
SAMPLE_NAME_DICT_JSON = DATA_DIR / "sample" / "oracc_name_dictionary_sample.json"
# Outputs of `--sample` runs (kept apart from the full-corpus outputs)
SAMPLE_EXTRACTED_CSV = DATA_DIR / "drehem_extracted_sample.csv"
SAMPLE_LINKED_RECORDS_CSV = DATA_DIR / "drehem_linked_records_sample.csv"

# ── ORACC name dictionary (built by drehem.names) ─────────────────────────
ORACC_ZIP_URLS = [
    "http://oracc.museum.upenn.edu/json/epsd2-admin-ur3.zip",
    "http://build-oracc.museum.upenn.edu/json/epsd2-admin-ur3.zip",
]
ORACC_CACHE_DIR = DATA_DIR / "oracc_cache"
NAME_DICT_JSON = DATA_DIR / "oracc_name_dictionary.json"
GLOSSARY_JSON = DATA_DIR / "oracc_glossary.json"

# ── Pipeline outputs ───────────────────────────────────────────────────────
EXTRACTED_CSV = DATA_DIR / "drehem_extracted.csv"
LINKED_RECORDS_CSV = DATA_DIR / "drehem_linked_records.csv"
DB_PATH = DATA_DIR / "drehem.db"
SAMPLE_DB_PATH = DATA_DIR / "drehem_sample.db"

# Pre-tokenized transliterations for the visualizer and the test suite.
TABLET_DATA_JSON = DATA_DIR / "tablet_data.json"

# ── Frozen thesis-era outputs (see data/thesis/README.md) ─────────────────
THESIS_DIR = DATA_DIR / "thesis"
THESIS_EXTRACTED_PUBLISHED = THESIS_DIR / "extracted_published_2026-05.csv"
THESIS_EXTRACTED_CORRECTED = THESIS_DIR / "extracted_corrected_2026-06.csv"

# ── Web tool ports ─────────────────────────────────────────────────────────
VISUALIZER_PORT = 8585
SEARCH_PORT = 8090
CALENDAR_PORT = 8899
