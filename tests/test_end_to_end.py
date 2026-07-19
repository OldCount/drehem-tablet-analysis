"""End-to-end test: the full pipeline on the bundled sample dataset.

Covers what `drehem run-all --sample` does, writing into a temp
directory: extraction -> linked records -> HTML dashboard.
"""

import csv

from drehem import config, dashboard
from drehem.extract import find_linked_records, process_database


def test_pipeline_on_sample(tmp_path):
    extracted = tmp_path / "extracted.csv"
    linked = tmp_path / "linked.csv"
    html = tmp_path / "dashboard.html"

    # Stage 1: extraction
    process_database(input_path=config.SAMPLE_DATABASE_CSV, output_path=extracted)
    rows = list(csv.DictReader(open(extracted, encoding="utf-8")))
    with open(config.SAMPLE_DATABASE_CSV, encoding="utf-8") as f:
        n_input = sum(1 for _ in csv.DictReader(f))
    assert len(rows) == n_input, "one output row per input tablet"

    # Every row keeps its identity and the parser committed to a verdict
    assert all(r["tablet_id"] for r in rows)
    assert all(r["extraction_score"] for r in rows)
    # The sample is drawn from high-confidence corpus tablets, so the
    # pipeline should recognize a transaction type for most of them.
    typed = sum(1 for r in rows if r["transaction_type"])
    assert typed / len(rows) > 0.8

    # Stage 2: linked records (sample is small; count just needs to be sane)
    find_linked_records(extracted_path=extracted, output_path=linked)
    assert linked.exists()

    # Stage 3: dashboard
    dashboard.main(input_path=extracted, output_path=html, open_browser=False)
    text = html.read_text(encoding="utf-8")
    assert len(text) > 10_000
    assert "<html" in text.lower()
