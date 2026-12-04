"""View or export monthly Gold rows selected by the publication catalog."""

import csv
import sqlite3
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
from botocore.exceptions import BotoCoreError, ClientError

from airline_lake.catalog import Catalog
from airline_lake.errors import InputError, LakeError
from airline_lake.gold import DATASETS
from airline_lake.pipeline import parse_period
from airline_lake.storage import ObjectStore

#These names select existing datasets, and they are not arbitrary SQL or filenames.
TEMPLATES = {
    "carrier_summary": "monthly_carrier",
    "origin_airport_summary": "monthly_origin_airport",
    "destination_airport_summary": "monthly_destination_airport",
    "route_summary": "monthly_route",
}


def export_csv(db, path):
    """Stream the current query to a new CSV, and remove our partial file on failure."""
    #Exclusive creation refuses to overwrite any existing file.
    with path.open("x", newline="", encoding="utf-8") as handle:
        try:
            writer = csv.writer(handle)
            writer.writerow([column[0] for column in db.description])
            while rows := db.fetchmany(1000):
                writer.writerows(rows)
            handle.flush()
        except Exception:
            handle.close()
            path.unlink(missing_ok=True)
            raise


def run_query(config, template, period_from, period_to, out=None):
    """Show up to 20 rows or export all rows, preserving monthly Gold metrics.

    Every requested month must have a publication for the selected dataset.
    Garage downloads and DuckDB spill files live in a temporary directory.
    This command does not publish outputs or create processing runs.
    """
    if template not in TEMPLATES:
        raise InputError(f"Unknown template. Choose: {', '.join(TEMPLATES)}")

    start_year, start_month = parse_period(period_from)
    end_year, end_month = parse_period(period_to)
    start = start_year * 12 + start_month - 1
    end = end_year * 12 + end_month - 1
    if start > end:
        raise InputError("--from must not be later than --to")

    if not config.catalog.path.is_file():
        raise InputError("Catalog not found. Publish a batch before querying it.")

    output = Path(out) if out is not None else None
    if output is not None and output.exists():
        raise InputError(f"Output already exists: {output}. Choose a new filename.")

    dataset = TEMPLATES[template]
    try:
        #Select official object keys, rather than scanning every uploaded run.
        catalog = Catalog(config.catalog.path)
        try:
            published = catalog.published_files(
                config.source.id, period_from, period_to, "gold", dataset
            )
        finally:
            catalog.close()

        months = [
            f"{n // 12:04d}-{n % 12 + 1:02d}"
            for n in range(start, end + 1)
        ]
        missing = [month for month in months if month not in published]
        if missing:
            raise InputError(
                f"No published {dataset} for: {', '.join(missing)}"
            )

        config.runtime.temp_dir.mkdir(parents=True, exist_ok=True)
        with TemporaryDirectory(
            prefix="query-", dir=config.runtime.temp_dir
        ) as folder:
            work = Path(folder)
            store = ObjectStore(config.storage)
            paths = []

            for month in months:
                for key in published[month]:
                    path = work / f"part-{len(paths)}.parquet"
                    store.get_file(key, path)
                    paths.append(str(path))

            with duckdb.connect(config={
                "memory_limit": config.runtime.duckdb_memory_limit,
                "threads": config.runtime.duckdb_threads,
                "temp_directory": str(work / "spill"),
            }) as db:
                db.read_parquet(
                    paths, hive_partitioning=False
                ).create_view("published_gold")

                row_count = db.execute(
                    "SELECT count(*) FROM published_gold"
                ).fetchone()[0]

                #Ordering columns come only from the existing Gold definitions.
                order = ", ".join(("year", "month", *DATASETS[dataset]))
                sql = f"SELECT * FROM published_gold ORDER BY {order}"

                if output is None:
                    db.sql(sql).show(max_rows=20, max_width=160)
                else:
                    output.parent.mkdir(parents=True, exist_ok=True)
                    db.execute(sql)
                    export_csv(db, output)

        return {
            "dataset": dataset,
            "periods": months,
            "row_count": row_count,
        }

    except FileExistsError as exc:
        raise InputError(
            "Output already exists. Choose a new filename."
        ) from exc
    except (
        OSError, sqlite3.Error, duckdb.Error, BotoCoreError, ClientError
    ) as exc:
        raise LakeError(f"Could not query published Gold: {exc}") from exc