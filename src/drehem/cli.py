"""Command-line interface for the Drehem pipeline.

Each pipeline stage is a subcommand, so stages can run (and fail)
independently:

    drehem dict         build the ORACC name dictionary (downloads ~40 MB)
    drehem extract      parse the CDLI database into structured records
    drehem dashboard    aggregate the records into a self-contained HTML page
    drehem visualize    serve the interactive tablet visualizer
    drehem calendar     Ur III calendar lookup / comparison page
    drehem mobile       build the offline mobile PWA
    drehem run-all      dict + extract + dashboard in one go

`--sample` on extract/dashboard/run-all uses the small dataset bundled
in data/sample/, so a fresh clone works without the 14 MB CDLI database
or any network access.
"""

import argparse
import logging
import sys
from pathlib import Path

from drehem import config

log = logging.getLogger("drehem.cli")

# How to get the full input data, shown whenever it is missing.
_DATABASE_HINT = (
    "The full CDLI database (drehem_database.csv, ~14 MB) is not bundled "
    "with the repository. See README.md ('Getting the full dataset') or "
    "run with --sample to use the bundled sample data."
)


def _setup_logging(verbose: bool) -> None:
    logging.basicConfig(
        level=logging.DEBUG if verbose else logging.INFO,
        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s",
        datefmt="%H:%M:%S",
    )


# ---------------------------------------------------------------------------
# Subcommands
# ---------------------------------------------------------------------------

def cmd_dict(args) -> int:
    from drehem import names

    if config.NAME_DICT_JSON.exists() and not args.force:
        log.info("Name dictionary already exists: %s (use --force to rebuild)",
                 config.NAME_DICT_JSON)
        return 0
    config.DATA_DIR.mkdir(parents=True, exist_ok=True)
    names.main()
    return 0


def _use_sample_dictionary_if_needed() -> None:
    """In sample mode, fall back to the bundled sample dictionary when the
    full ORACC dictionary has not been built."""
    from drehem import names

    if config.NAME_DICT_JSON.exists():
        return
    if config.SAMPLE_NAME_DICT_JSON.exists():
        log.info("Using bundled sample name dictionary (%s)",
                 config.SAMPLE_NAME_DICT_JSON.name)
        names.use_dictionary(config.SAMPLE_NAME_DICT_JSON)
    else:
        log.warning("No name dictionary found — names will not be normalized "
                    "(run `drehem dict` to build it)")


def cmd_extract(args) -> int:
    from drehem import extract

    if args.sample:
        input_path = config.SAMPLE_DATABASE_CSV
        output_path = config.SAMPLE_EXTRACTED_CSV
        linked_path = config.SAMPLE_LINKED_RECORDS_CSV
        _use_sample_dictionary_if_needed()
    else:
        input_path = config.DATABASE_CSV
        output_path = config.EXTRACTED_CSV
        linked_path = config.LINKED_RECORDS_CSV

    if args.input:
        input_path = Path(args.input)
    if args.output:
        output_path = Path(args.output)

    if not input_path.exists():
        log.error("Input database not found: %s", input_path)
        if not args.sample:
            log.error(_DATABASE_HINT)
        return 1

    log.info("Extracting %s -> %s", input_path.name, output_path.name)
    extract.process_database(input_path=input_path, output_path=output_path)
    extract.find_linked_records(extracted_path=output_path, output_path=linked_path)
    return 0


def cmd_load(args) -> int:
    from drehem import db

    if args.sample:
        extracted, linked, db_path = (config.SAMPLE_EXTRACTED_CSV,
                                      config.SAMPLE_LINKED_RECORDS_CSV,
                                      config.SAMPLE_DB_PATH)
    else:
        extracted, linked, db_path = (config.EXTRACTED_CSV,
                                      config.LINKED_RECORDS_CSV,
                                      config.DB_PATH)
    if not extracted.exists():
        log.error("Extracted records not found: %s — run `drehem extract%s` first",
                  extracted, " --sample" if args.sample else "")
        return 1
    db.load(extracted, linked, db_path)
    return 0


def cmd_stats(args) -> int:
    from drehem import db

    db_path = config.SAMPLE_DB_PATH if args.sample else config.DB_PATH
    if not db_path.exists():
        log.error("Database not found: %s — run `drehem load%s` first",
                  db_path, " --sample" if args.sample else "")
        return 1
    db.stats(db_path)
    return 0


def cmd_dashboard(args) -> int:
    from drehem import dashboard

    if args.sample:
        input_path = config.SAMPLE_EXTRACTED_CSV
        output_path = config.WEB_DIR / "thesis_dashboard_sample.html"
    else:
        input_path = config.EXTRACTED_CSV
        output_path = config.WEB_DIR / "thesis_dashboard.html"

    if not input_path.exists():
        log.error("Extracted records not found: %s — run `drehem extract%s` first",
                  input_path, " --sample" if args.sample else "")
        return 1

    dashboard.main(input_path=input_path, output_path=output_path,
                   open_browser=args.open)
    return 0


def cmd_visualize(args) -> int:
    from drehem import visualizer

    if args.tablet:
        import json
        tablets = visualizer.load_database()
        if args.tablet not in tablets:
            log.error("Tablet %s not found", args.tablet)
            return 1
        row = tablets[args.tablet]
        data = visualizer.annotate_tablet(
            args.tablet, row["transliteration"], row.get("dates_referenced", "")
        )
        print(json.dumps(data, indent=2, ensure_ascii=False))
        return 0

    visualizer.serve(args.port)
    return 0


def cmd_calendar(args) -> int:
    from drehem import ur3_calendar

    ur3_calendar.main(args.args)
    return 0


def cmd_mobile(args) -> int:
    from drehem import mobile

    mobile.main(["--skip-tablets"] if args.skip_tablets else [])
    return 0


def cmd_run_all(args) -> int:
    if args.sample:
        log.info("=== Stage 1/4: name dictionary (sample mode: using bundled sample) ===")
    else:
        log.info("=== Stage 1/4: name dictionary ===")
        rc = cmd_dict(argparse.Namespace(force=args.force))
        if rc != 0:
            return rc

    log.info("=== Stage 2/4: extraction ===")
    rc = cmd_extract(argparse.Namespace(sample=args.sample, input=None, output=None))
    if rc != 0:
        return rc

    log.info("=== Stage 3/4: database load ===")
    rc = cmd_load(argparse.Namespace(sample=args.sample))
    if rc != 0:
        return rc

    log.info("=== Stage 4/4: dashboard ===")
    rc = cmd_dashboard(argparse.Namespace(sample=args.sample, open=False))
    if rc != 0:
        return rc

    log.info("Pipeline finished.")
    return 0


# ---------------------------------------------------------------------------
# Parser
# ---------------------------------------------------------------------------

def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="drehem",
        description="Pipeline for the animal administration of Puzriš-Dagan "
                    "(Ur III): CDLI transliterations -> structured records "
                    "-> analyses and visualizations.",
    )
    parser.add_argument("-v", "--verbose", action="store_true",
                        help="debug-level logging")
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("dict", help="build the ORACC name dictionary")
    p.add_argument("--force", action="store_true", help="rebuild even if present")
    p.set_defaults(func=cmd_dict)

    p = sub.add_parser("extract", help="parse transliterations into structured records")
    p.add_argument("--sample", action="store_true", help="use the bundled sample dataset")
    p.add_argument("--input", help="override the input database CSV")
    p.add_argument("--output", help="override the output CSV")
    p.set_defaults(func=cmd_extract)

    p = sub.add_parser("load", help="load extracted records into the SQLite database")
    p.add_argument("--sample", action="store_true", help="load the sample extraction output")
    p.set_defaults(func=cmd_load)

    p = sub.add_parser("stats", help="dataset health report (counts, quarantine, coverage)")
    p.add_argument("--sample", action="store_true", help="report on the sample database")
    p.set_defaults(func=cmd_stats)

    p = sub.add_parser("dashboard", help="build the self-contained HTML dashboard")
    p.add_argument("--sample", action="store_true", help="use the sample extraction output")
    p.add_argument("--open", action="store_true", help="open the result in a browser")
    p.set_defaults(func=cmd_dashboard)

    p = sub.add_parser("visualize", help="serve the interactive tablet visualizer")
    p.add_argument("--port", type=int, default=config.VISUALIZER_PORT)
    p.add_argument("--tablet", help="print one tablet's annotation as JSON and exit")
    p.set_defaults(func=cmd_visualize)

    p = sub.add_parser("calendar", help="Ur III calendar lookup (e.g. `drehem calendar AS.5.10`)")
    p.add_argument("args", nargs="*", help="lookup query, or --html to build the web page")
    p.set_defaults(func=cmd_calendar)

    p = sub.add_parser("mobile", help="build the offline mobile PWA")
    p.add_argument("--skip-tablets", action="store_true",
                   help="skip the slow per-tablet annotation step")
    p.set_defaults(func=cmd_mobile)

    p = sub.add_parser("run-all", help="dict + extract + dashboard")
    p.add_argument("--sample", action="store_true", help="run on the bundled sample dataset")
    p.add_argument("--force", action="store_true", help="rebuild stages even if outputs exist")
    p.set_defaults(func=cmd_run_all)

    return parser


def main(argv=None) -> int:
    args = build_parser().parse_args(argv)
    _setup_logging(args.verbose)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
