"""Connect the existing stages for a prototype CSV-to-Gold run.

Completed outputs are uploaded to Garage and retained locally. This function
does not yet lock batches, skip published input, write reports, or publish to
SQLite. OUTPUTS_READY describes completed files, not a catalog publication.
"""

from __future__ import annotations

import re
import subprocess
from datetime import date
from pathlib import Path

from airline_lake.config import ProjectConfig
from airline_lake.context import RunContext
from airline_lake.errors import InputError
from airline_lake.gold import aggregate
from airline_lake.identity import file_sha256, make_batch_id, new_run_id
from airline_lake.ingest import BRONZE_FILENAME, ingest
from airline_lake.silver import SILVER_FILENAME, read_bronze


def code_version() -> str:
    """Record a Git revision with a dirty marker, or an honest ZIP fallback."""
    try:
        result = subprocess.run(
            ["git", "describe", "--always", "--dirty", "--abbrev=40"],
            cwd=Path(__file__).resolve().parents[2],
            capture_output=True, text=True, check=False,
        )
    except OSError:
        return "unversioned"
    return result.stdout.strip() if result.returncode == 0 else "unversioned"


def run_batch(config: ProjectConfig, csv_path: Path, period: str) -> dict:
    """Process one supported monthly CSV through Raw, Bronze, Silver, and Gold.

    Every attempt shares one RunContext and uses a fresh run directory.
    Pass each stage's verified flight descriptor to the next stage. Exceptions
    stop processing and reach the CLI, and partial files may remain after failure.
    Keep the source CSV unchanged while this command runs.
    """
    if not re.fullmatch(r"[0-9]{4}-[0-9]{2}", period):
        raise InputError("Period must use YYYY-MM")
    year, month = map(int, period.split("-"))
    try:
        date(year, month, 1)
    except ValueError as exc:
        raise InputError("Period must contain a valid year and month") from exc
    csv_path = Path(csv_path)
    if not csv_path.is_file():
        raise InputError(f"CSV file not found: {csv_path}")

    #All current stages implement the version-1 flight contract.
    context = RunContext(
        config, new_run_id(), make_batch_id(config.source.id, file_sha256(csv_path)),
        year, month, code_version(), 1,
    )
    work = config.runtime.temp_dir / context.run_id

    #Ingestion preserves Raw and returns Bronze plus its verified descriptor.
    bronze = ingest(context, csv_path)
    bronze_output = next(
        f for f in bronze.files if f.layer == "bronze" and f.dataset == "flights"
    )
    silver = read_bronze(context, work / "bronze" / BRONZE_FILENAME, bronze_output)
    silver_output = next(
        f for f in silver.files if f.layer == "silver" and f.dataset == "flights"
    )
    gold = aggregate(context, work / "silver" / SILVER_FILENAME, silver_output)

    return {
        "status": "OUTPUTS_READY",
        "published": False,
        "run_id": context.run_id,
        "batch_id": context.batch_id,
        "counts": bronze.counts | silver.counts | gold.counts,
        "warnings": bronze.warnings + silver.warnings + gold.warnings,
        "gold_files": {
            f.dataset: {
                "local_path": str(work / "gold" / f"{f.dataset}.parquet"),
                "object_key": f.key,
                "row_count": f.row_count,
            }
            for f in gold.files
        },
    }