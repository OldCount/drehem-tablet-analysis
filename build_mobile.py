#!/usr/bin/env python3
"""Build a self-contained mobile PWA from the Drehem visualizer.

Pre-computes all tablet annotations and aggregations into static JSON
files so the app works without the Python backend.  The result lives
in  mobile/  and can be served by any static file server (including
the bundled serve.py).

Usage:
    python build_mobile.py          # full build
    python build_mobile.py --skip-tablets   # rebuild everything except tablet chunks
"""

import csv
import json
import os
import shutil
import sys
import time
import argparse
from collections import defaultdict
from pathlib import Path

BASE_DIR = Path(__file__).parent
MOBILE_DIR = BASE_DIR / "mobile"
DATA_DIR = MOBILE_DIR / "data"
TABLETS_DIR = DATA_DIR / "tablets"

sys.path.insert(0, str(BASE_DIR))
from tablet_visualizer import (
    annotate_tablet, load_database, build_tablet_index,
    compute_corpus_stats, compute_timeline_data,
    compute_animals_timeline, aggregate_recipients_timeline,
)


def write_json(path, data):
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, separators=(",", ":"))
    size = os.path.getsize(path)
    print(f"  {path.relative_to(MOBILE_DIR)}  ({size / 1024:.0f} KB)")


def build_tablets(tablets):
    """Pre-compute all tablet annotations, grouped by 3-digit ID prefix."""
    print("\nAnnotating tablets...")
    chunks = defaultdict(dict)
    total = len(tablets)
    t0 = time.time()
    errors = 0

    for i, (tid, row) in enumerate(tablets.items(), 1):
        if i % 500 == 0 or i == total:
            elapsed = time.time() - t0
            rate = i / elapsed
            eta = (total - i) / rate
            print(f"  {i}/{total}  ({rate:.0f}/s, ETA {eta:.0f}s)")
        try:
            data = annotate_tablet(
                tid, row["transliteration"], row.get("dates_referenced", "")
            )
            data["designation"] = row.get("designation", "")
            data["date_of_origin"] = row.get("dates_referenced", "")
        except Exception as e:
            errors += 1
            continue

        prefix = tid[:3]
        chunks[prefix][tid] = data

    TABLETS_DIR.mkdir(parents=True, exist_ok=True)
    for prefix, chunk in sorted(chunks.items()):
        write_json(TABLETS_DIR / f"{prefix}.json", chunk)

    manifest = {p: list(c.keys()) for p, c in sorted(chunks.items())}
    write_json(DATA_DIR / "chunks.json", manifest)

    elapsed = time.time() - t0
    print(f"  Done: {total - errors} tablets in {len(chunks)} chunks ({elapsed:.0f}s, {errors} errors)")


def build_static_data(tablets):
    """Pre-compute index, stats, timeline, animals timeline."""
    print("\nBuilding index...")
    index = build_tablet_index()
    write_json(DATA_DIR / "index.json", index)

    print("Building stats...")
    stats = compute_corpus_stats(index)
    write_json(DATA_DIR / "stats.json", stats)

    print("Building officials timeline...")
    timeline = compute_timeline_data()
    write_json(DATA_DIR / "timeline.json", timeline)

    print("Building animals timeline (default)...")
    animals = compute_animals_timeline()
    write_json(DATA_DIR / "animals.json", animals)

    print("Building recipients timeline (deity lens)...")
    recip = aggregate_recipients_timeline(lens="deity")
    write_json(DATA_DIR / "recipients_deity.json", recip)

    print("Building recipients timeline (destcat lens)...")
    recip2 = aggregate_recipients_timeline(lens="destcat")
    write_json(DATA_DIR / "recipients_destcat.json", recip2)

    print("Building recipients timeline (destination lens)...")
    recip3 = aggregate_recipients_timeline(lens="destination")
    write_json(DATA_DIR / "recipients_destination.json", recip3)


def copy_frontend():
    """Copy and patch frontend files for offline use."""
    print("\nCopying frontend files...")
    for name in ["style.css", "app.js"]:
        src = BASE_DIR / name
        if src.exists():
            shutil.copy2(src, MOBILE_DIR / name)
            print(f"  {name}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--skip-tablets", action="store_true",
                        help="Skip the slow tablet annotation step")
    args = parser.parse_args()

    MOBILE_DIR.mkdir(parents=True, exist_ok=True)
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    TABLETS_DIR.mkdir(parents=True, exist_ok=True)

    print("Loading database...")
    tablets = load_database()
    print(f"  {len(tablets)} tablets loaded")

    build_static_data(tablets)

    if not args.skip_tablets:
        build_tablets(tablets)
    else:
        print("\nSkipping tablet annotation (--skip-tablets)")

    copy_frontend()

    print(f"\nBuild complete! Files in: {MOBILE_DIR}")
    print(f"To serve:  cd {MOBILE_DIR.name} && python3 serve.py")


if __name__ == "__main__":
    main()
