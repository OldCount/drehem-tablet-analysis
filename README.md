# Drehem tablet analysis

[![CI](https://github.com/OldCount/drehem-tablet-analysis/actions/workflows/ci.yml/badge.svg)](https://github.com/OldCount/drehem-tablet-analysis/actions/workflows/ci.yml)

This is the pipeline I built for my BA thesis on the animal
administration of the Ur III state. It reads roughly 16,800
transliterated cuneiform tablets from Puzriš-Dagan (modern Drehem,
around 2050 BC) and works out who handed over which animals, how many,
who received them, for which deity or destination, and on what date.
Every headline number in the thesis can be recomputed from this
repository.

The tablets are 4,000-year-old administrative receipts written in
Sumerian. The transliterations come from the
[CDLI](https://cdli.mpiwg-berlin.mpg.de/) catalogue in ATF format, and
the parser is rule-based. It leans on long word lists I collected while
writing the thesis, covering animal terms, officials, month names and
transaction formulae.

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

Each stage is a subcommand of one CLI (`drehem dict | extract | load |
stats | dashboard | visualize | calendar | mobile | run-all`) with its
own logging and exit code. The parsing core uses only the standard
library. I considered pandas and concluded the rule-based parsing would
not get any simpler with it, so `csv`, `re` and `dataclasses` do the
work, and matplotlib only comes in as an optional extra for rebuilding
the thesis figures. All paths live in `drehem/config.py`; setting
`DREHEM_DATA_DIR` points the pipeline at a different data directory,
which is how the tests simulate a fresh clone.

## Quickstart

```bash
git clone https://github.com/OldCount/drehem-tablet-analysis.git
cd drehem-tablet-analysis
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -e ".[dev]"

pytest                        # ~500 tests, ~3 s
drehem run-all --sample       # full pipeline on the bundled 69-tablet sample
drehem stats --sample         # dataset health report
```

The sample run extracts structured records from the 69 tablets bundled
in `data/sample/`, loads them into an SQLite database and writes an
interactive dashboard to `web/thesis_dashboard_sample.html`.

### Docker

```bash
docker build -t drehem .
docker run --rm drehem                                   # pipeline on the sample
docker run --rm -v /path/to/data:/app/data drehem drehem run-all   # full corpus
```

### Running on the full corpus

The full 14 MB CDLI export is not part of the repo, since that data is
not mine to redistribute. Export the Puzriš-Dagan corpus from the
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

The thesis's central figure shows how offerings to each deity move with
the seasons. Boxed cells are festival months predicted from the cultic
calendar, and a permutation test confirms the peaks.

![Seasonality heatmap: offerings per deity per month](docs/img/seasonality_heatmap.png)

## Database schema

`drehem load` checks the extracted records and loads them into SQLite.
A value that fails a sanity check ends up in the `quarantine` table
together with the reason, so `drehem stats` can show exactly what was
set aside. Think of a 14th month, a regnal year the king never reached,
or a junk ruler label like `00`.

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

On the full corpus all 16,848 rows load, with 480 quarantined field
values. Most of those are junk ruler labels and a few are impossible
dates.

## Data model (extraction CSV)

`drehem extract` produces one row per tablet with ~50 fields. The
important ones:

| Field group | Fields | Notes |
|---|---|---|
| Identity | `tablet_id`, `designation` | CDLI P-number and publication |
| Date | `ruler`, `regnal_year`, `month_number`, `month_span`, `day` | Ur III regnal calendar |
| Transaction | `transaction_type` | delivery (mu-kux), transfer (i₃-dab₅), expenditure (ba-zi), receipt (šu ba-ti), … |
| People | `source`, `receiver`, `intermediary`, `commissioner` + `*_normalized`, `*_office` | roles from the formulae; offices via a 53-official mapping (Tsouparopoulou) |
| Animals | `animals_detail`, `total_animals`, `total_animals_certain` / `_uncertain` / `_resolved` | counting that accounts for tablet damage; imputed counts carry a flag |
| Cult | `divine_recipients`, `deity_animals`, `deity_offerings`, `place_animals` | per-deity animal allocation with certainty tracking |
| Quality | `extraction_score`, `preservation_score`, `has_transliteration` | quality scores to filter on before analysis |

## Testing and reproducibility

The whole suite runs on the bundled sample, so `pytest` works on a
fresh clone in a few seconds.

While writing the thesis I checked about fifty tablets by hand against
the published editions. The 24 trickiest ones became the ground truth
for the test suite, with every verified field as a test case. The
extractor still gets two of those fields wrong. Those two tests are
marked as expected failures so they stay on the radar, and
[docs/known_issues.md](docs/known_issues.md) describes them. A second
set of tests compares seven fields on 200 high-confidence tablets
against a frozen snapshot, which catches accidental behavior changes.
The pipeline is deterministic.

The thesis numbers are pinned separately, because they should stay
checkable while the parser keeps improving. The exact CSVs they were
computed from are kept under `data/thesis/`, with a README that
explains each file, and the scripts in `scripts/reproduce_thesis/`
recompute every headline number from them. Each script exits non-zero
if a number stops matching the thesis.

## Repository layout

```
src/drehem/       the pipeline package (extract, names, dashboard, visualizer, cli, config)
tests/            pytest suite + ground truth + regression snapshot
data/sample/      committed 69-tablet sample (everything else in data/ is generated)
scripts/          thesis one-offs: figures, analyses, reproduction checks
web/              static assets for the visualizer, name search, mobile PWA
docs/             reports, known-issues log, README images
```

## Sources and credit

The transliterations come from the public catalogue of the
[Cuneiform Digital Library Initiative (CDLI)](https://cdli.mpiwg-berlin.mpg.de/).
Name normalization uses [ORACC epsd2/admin/ur3](http://oracc.org/epsd2/u3adm)
(CC BY-SA). The office attributions follow Tsouparopoulou, *The Ur III
Administration at Drehem* (2013). The code is MIT-licensed. The CDLI
and ORACC data stay under their own licenses. The interpretation and
any mistakes in here are mine.
