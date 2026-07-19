# Drehem tablet analysis

[![CI](https://github.com/OldCount/drehem-tablet-analysis/actions/workflows/ci.yml/badge.svg)](https://github.com/OldCount/drehem-tablet-analysis/actions/workflows/ci.yml)

A data pipeline that turns ~16,800 cuneiform tablet transliterations from
Puzriš-Dagan (Drehem, Ur III period, ~2050 BC) into a structured dataset of
animal transactions: who delivered which animals, who received them, for
which deity or destination, and when. It powered my BA thesis on the animal
administration of the Ur III state (graded 9/10, results cited in an
upcoming dissertation), and every headline number in that thesis can be
recomputed from this repository.

The raw material is the [CDLI](https://cdli.mpiwg-berlin.mpg.de/) catalogue
of administrative tablets — 4,000-year-old receipts written in Sumerian —
which the pipeline parses with a rule-based extractor built on the ATF
transliteration format.

## Architecture

```mermaid
flowchart LR
    CDLI[(CDLI catalogue\ndrehem_database.csv)] --> EX
    ORACC[(ORACC epsd2\nname data)] --> DICT[drehem dict\nname dictionary]
    DICT --> EX[drehem extract\nclean + parse ATF]
    EX --> REC[structured records\ndrehem_extracted.csv]
    REC --> LINK[linked-record pairs]
    REC --> DB[drehem load\nvalidate -> SQLite]
    DB --> STATS[drehem stats\ndataset health report]
    REC --> DASH[drehem dashboard\nself-contained HTML]
    REC --> VIS[drehem visualize\ninteractive tablet viewer]
    REC --> FIG[scripts/figures\nthesis figures]
```

Stages are subcommands of one CLI (`drehem dict | extract | dashboard |
visualize | calendar | mobile | run-all`), each with its own logging and
exit code. The parsing core is pure standard library; matplotlib and
friends are an optional extra.

## Quickstart

```bash
git clone https://github.com/OldCount/drehem-tablet-analysis.git
cd drehem-tablet-analysis
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -e ".[dev]"

pytest                        # ~500 tests, ~3 s, no network needed
drehem run-all --sample       # full pipeline on the bundled 69-tablet sample
drehem stats --sample         # dataset health report
```

The sample run extracts structured records from `data/sample/`, loads
them into a validated SQLite database, and writes an interactive
dashboard to `web/thesis_dashboard_sample.html`. Everything works
offline: the repo bundles a 69-tablet sample of the corpus plus a
matching slice of the name dictionary.

### Docker

```bash
docker build -t drehem .
docker run --rm drehem                                   # pipeline on the sample
docker run --rm -v /path/to/data:/app/data drehem drehem run-all   # full corpus
```

### Running on the full corpus

The full 14 MB CDLI export is not distributed with the repo (it is not
mine to redistribute). Export the Puzriš-Dagan corpus from the
[CDLI catalogue](https://cdli.mpiwg-berlin.mpg.de/) (provenience
"Puzriš-Dagan", with transliterations) as `data/drehem_database.csv`,
then:

```bash
drehem dict        # one-time ORACC download (~40 MB) for name normalization
drehem extract     # ~90 s: 16,848 tablets -> data/drehem_extracted.csv
drehem load        # validate + load into data/drehem.db
drehem stats       # counts, quarantine breakdown, coverage per ruler
drehem dashboard
```

## Example output

Seasonality of offerings per deity — the thesis's central figure. Festival
months predicted from the cultic calendar (boxed cells) show offering
peaks confirmed by a permutation test:

![Seasonality heatmap: offerings per deity per month](docs/img/seasonality_heatmap.png)

## Database schema

`drehem load` validates the extracted records and loads them into
SQLite (plain portable SQL — swapping in PostgreSQL is a driver change,
not a redesign). Validation never drops data silently: rows that fail
hard checks (missing/duplicate id) and field values that fail range
checks (impossible months, regnal years beyond a ruler's reign, junk
ruler labels) land in a `quarantine` table with the reason, visible in
`drehem stats`.

```mermaid
erDiagram
    tablets ||--o{ tablet_persons : "persons per role"
    tablets ||--o{ animal_entries : "animal line items"
    tablets ||--o{ deity_allocations : "per-deity counts"
    tablets ||--o{ quarantine : "rejected values + reason"
    tablets }o--o{ linked_records : "same-day pairs"

    tablets {
        TEXT tablet_id PK
        TEXT ruler
        INTEGER regnal_year
        INTEGER month_number
        INTEGER day
        TEXT transaction_type
        INTEGER total_animals
        TEXT source_office
        TEXT receiver_office
        TEXT extraction_score
    }
    tablet_persons {
        TEXT tablet_id FK
        TEXT role
        TEXT name
        TEXT normalized_name
    }
    animal_entries {
        TEXT tablet_id FK
        TEXT animal
        INTEGER count
        INTEGER is_imputed
    }
    deity_allocations {
        TEXT tablet_id FK
        TEXT deity
        INTEGER animals
        INTEGER offerings
        INTEGER provisions
    }
    quarantine {
        TEXT tablet_id
        TEXT field
        TEXT value
        TEXT reason
    }
```

On the full corpus, `drehem stats` reports 16,848/16,848 rows loaded
with 480 field values quarantined (475 junk ruler labels such as `00`,
2 impossible days, 2 impossible months, 1 regnal year outside the
ruler's reign).

## Data model (extraction CSV)

`drehem extract` produces one row per tablet with ~50 fields. The
important ones:

| Field group | Fields | Notes |
|---|---|---|
| Identity | `tablet_id`, `designation` | CDLI P-number and publication |
| Date | `ruler`, `regnal_year`, `month_number`, `month_span`, `day` | Ur III regnal calendar |
| Transaction | `transaction_type` | delivery (mu-kux), transfer (i₃-dab₅), expenditure (ba-zi), receipt (šu ba-ti), … |
| People | `source`, `receiver`, `intermediary`, `commissioner` + `*_normalized`, `*_office` | roles from formulae; offices via a 53-official mapping (Tsouparopoulou) |
| Animals | `animals_detail`, `total_animals`, `total_animals_certain` / `_uncertain` / `_resolved` | damage-aware counting; imputation is always flagged, never silent |
| Cult | `divine_recipients`, `deity_animals`, `deity_offerings`, `place_animals` | per-deity animal allocation with certainty tracking |
| Quality | `extraction_score`, `preservation_score`, `has_transliteration` | filter before analysis; nothing is dropped silently |

## Testing and reproducibility

- **Gold standard** — 24 hand-verified tablets, every expected field is a
  test case; the two known extractor misses are strict `xfail`s pointing
  at [docs/known_issues.md](docs/known_issues.md).
- **Regression** — a frozen snapshot pins seven fields for 200
  high-confidence tablets; 52 of them are bundled so the check runs on
  every clone.
- **Determinism** — two runs of the pipeline produce byte-identical
  output (verified by sha256).
- **Thesis reproduction** — `scripts/reproduce_thesis/` recomputes every
  headline number in the thesis from frozen thesis-era outputs and exits
  non-zero if any of them drifts.

## Repository layout

```
src/drehem/       the pipeline package (extract, names, dashboard, visualizer, cli, config)
tests/            pytest suite + ground truth + regression snapshot
data/sample/      committed 69-tablet sample (everything else in data/ is generated)
scripts/          thesis one-offs: figures, analyses, reproduction checks
web/              static assets for the visualizer, name search, mobile PWA
docs/             reports, known-issues log, README images
```

## Design decisions

- **Stdlib-only core.** The parser processes 16,848 tablets in ~90 s with
  `csv` + `re` + `dataclasses`; pandas would add a dependency without
  making the rule-based extraction simpler. Heavy libraries are opt-in
  extras (`pip install -e ".[figures]"`).
- **src layout + one config module.** Every path and endpoint lives in
  `drehem/config.py`; `DREHEM_DATA_DIR` relocates all data (used by the
  tests to simulate a fresh clone).
- **Frozen thesis outputs.** The exact CSVs behind the thesis live under
  `data/thesis/` (documented provenance, rebuildable from git history),
  so the pipeline can keep evolving without touching what the thesis
  claims.
- **Known failures are visible.** Extractor shortcomings are strict
  expected-failure tests, not deleted assertions: the suite fails the day
  they silently start passing.

## Data sources

Transliterations: [CDLI](https://cdli.mpiwg-berlin.mpg.de/). Lemmatization
data: [ORACC epsd2/admin/ur3](http://oracc.org/epsd2/u3adm) (CC BY-SA).
Office attributions follow Tsouparopoulou, *The Ur III Administration at
Drehem* (2013). Code is MIT-licensed; the data keeps its own terms.
