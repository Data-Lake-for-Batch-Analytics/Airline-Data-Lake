"""Command-line entry point

    python -m airline_lake doctor
    python -m airline_lake ingest --file data/incoming/2024-01.csv --period 2024-01
    python -m airline_lake status --run RUN_ID
    python -m airline_lake query  --template route_summary --from 2024-01 --to 2024-12

Exit codes:
    0 = SUCCEEDED or SKIPPED
    1 = processing or storage failure
    2 = invalid input or period conflict
"""

from __future__ import annotations

import argparse

DEFAULT_CONFIG = "config/project.yml"


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="airline_lake", description="Airline Operations Data Lake pipeline"
    )
    parser.add_argument("--config", default=DEFAULT_CONFIG, help="path to project.yml")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("doctor", help="check that Garage, Python and DuckDB are set up correctly")

    ls = sub.add_parser("ls", help = "list objects in Garage (all of them, or those under --prefix)")
    ls.add_argument("--prefix", default = "", help = "only keys starting with this, e.g. bronze/")

    ingest = sub.add_parser("ingest", help="load one monthly flight file")
    ingest.add_argument("--file", required=True, help="path to the monthly CSV")
    ingest.add_argument("--period", required=True, help="reporting month, YYYY-MM")

    status = sub.add_parser("status", help="show what happened in a run")
    status.add_argument("--run", required=True, help="run ID printed by `ingest`")

    query = sub.add_parser(
    "query", help="view or export published monthly Gold results"
    )
    query.add_argument(
        "--template",
        required=True,
        help=(
            "carrier_summary, origin_airport_summary, "
            "destination_airport_summary, or route_summary"
        ),
    )
    query.add_argument("--from", dest="period_from", required=True, help="first month, YYYY-MM")
    query.add_argument("--to", dest="period_to", required=True, help="last month, YYYY-MM")
    query.add_argument("--out", help="write results to this CSV instead of the screen")

    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.command == "ingest":
        import json
        import sys
        from pathlib import Path

        from airline_lake.config import load_config
        from airline_lake.errors import LakeError
        from airline_lake.pipeline import run_batch

        try:
            result = run_batch(load_config(args.config), Path(args.file), args.period)
        except LakeError as exc:
            print(f"{exc.code}: {exc}", file=sys.stderr)
            return exc.exit_code
        print(json.dumps(result, indent=2))
        return 0
    
    if args.command == "status":
        import json
        import sys

        from airline_lake.config import load_config
        from airline_lake.errors import LakeError
        from airline_lake.pipeline import run_status

        try:
            run = run_status(load_config(args.config), args.run)
        except LakeError as exc:
            print(f"{exc.code}: {exc}", file=sys.stderr)
            return exc.exit_code
        print(json.dumps(run, indent=2))
        return 0

    if args.command == "query":
        import sys

        from airline_lake.config import load_config
        from airline_lake.errors import LakeError
        from airline_lake.query import run_query

        try:
            result = run_query(
                load_config(args.config), args.template,
                args.period_from, args.period_to, args.out,
            )
        except LakeError as exc:
            print(f"{exc.code}: {exc}", file=sys.stderr)
            return exc.exit_code

        if args.out:
            print(f"Exported {result['row_count']} rows to {args.out}")
        else:
            print(
                f"{result['row_count']} rows available; "
                "preview shows up to 20."
            )
        return 0

    
    if args.command == "ls":
        from airline_lake.storage import ObjectStore
        from airline_lake.config import load_config

        store = ObjectStore(config = load_config(args.config).storage)
        for obj in store.list_objects(args.prefix):
            print(f"{obj.size_bytes:>12,}  {obj.key}")
        return 0
    
    return 0
