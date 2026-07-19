# Frozen thesis-era outputs

These files are the exact pipeline outputs the BA thesis (June 2026) was
built on. They are kept frozen so the numbers in the thesis stay
reproducible even as the pipeline evolves; `scripts/reproduce_thesis/`
and `scripts/figures/` read from here.

| File | What it is |
|------|------------|
| `extracted_published_2026-05.csv` | Extraction as of the thesis submission (May 2026). Basis for the attestation counts and §3.1 margins. Regenerate by checking out the parser at commit `9e90ed3` and running it against `data/drehem_database.csv`. |
| `extracted_corrected_2026-06.csv` | The ša₃-bi-ta-corrected extraction (June 2026) behind figure 2 and the corrected corpus totals. Current pipeline output is identical except for the order inside the `divine_recipients` field on 3 tablets (the field's order used to vary per run; it is deterministic since commit "Make divine_recipients ordering deterministic"). |
| `linked_records_2026-06.csv` | Linked-record pairs from the June 2026 run; byte-identical to current pipeline output. |

These CSVs are not committed (see `.gitignore`); this README documents
their provenance so they can be rebuilt from the raw database plus git
history.
