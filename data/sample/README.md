# Bundled sample dataset

A deterministic 69-tablet subset of the full corpus, small enough to
commit, so that the test suite and `drehem run-all --sample` work on a
fresh clone without the 14 MB database or network access.

| File | Contents |
|------|----------|
| `drehem_database_sample.csv` | Verbatim rows from `drehem_database.csv` (CDLI catalogue + ATF transliterations): every ground-truth tablet from `tests/data/ground_truth.json` plus 52 regression-snapshot tablets. |
| `oracc_name_dictionary_sample.json` | The ORACC name dictionary filtered to entries these tablets can hit, plus all deity (DN) entries. Sample runs produce byte-identical records to full-corpus runs for these tablets (verified when the sample is rebuilt). |

Rebuild with `python scripts/make_sample.py` (requires the full database
and dictionary in `data/`).

Transliterations originate from the [Cuneiform Digital Library
Initiative (CDLI)](https://cdli.mpiwg-berlin.mpg.de/); name data from
[ORACC epsd2/admin/ur3](http://oracc.org/epsd2/u3adm) (CC BY-SA). Used
here as a minimal research/test sample with attribution.
