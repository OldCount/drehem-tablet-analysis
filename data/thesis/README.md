# Frozen thesis-era outputs

These files are the exact pipeline outputs the BA thesis (June 2026) was
built on. They are kept frozen so the numbers in the thesis stay
reproducible even as the pipeline evolves; `scripts/reproduce_thesis/`
and `scripts/figures/` read from here.

| File | What it is |
|------|------------|
| `extracted_published_2026-05.csv` | The extraction behind the thesis text and the §3.1 margins (CDLI snapshot of 26 May 2026). Produced by the parser at commit `9e90ed3` (29 May 2026); a manual backup made three days before the hand-in, `_archive/drehem_extract_BACKUP_2026-06-12.py`, is byte-identical to that commit, which settles that the parser did not change between the last May commit and the submission. The CSV itself is a July 2026 regeneration from that state (the original file was lost with the machine it lived on). Every aggregate recorded during the June verification round matches it exactly — the figure-2 bucket totals to the animal, the double-counting factors, and the §3.1 margins (see `logs/2026-06-10_dubbeltellingsfactor.md` and `logs/2026-06-11_feedback_robustness.md`). Byte-identity with the lost original cannot be checked, because this parser version wrote the `divine_recipients` field in a per-run order. |
| `extracted_corrected_2026-06.csv` | The ša₃-bi-ta-corrected extraction (June 2026) behind figure 2 and the corrected corpus totals. Current pipeline output is identical except for the order inside the `divine_recipients` field on 3 tablets (the field's order used to vary per run; it is deterministic since commit "Make divine_recipients ordering deterministic"). |
| `linked_records_2026-06.csv` | Linked-record pairs from the June 2026 run; byte-identical to current pipeline output. |

These CSVs are not committed (see `.gitignore`); this README documents
their provenance so they can be rebuilt from the raw database plus git
history.
