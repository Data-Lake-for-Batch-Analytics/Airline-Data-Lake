"""The orchestrator of the entire pipeline: runs one monthly batch from CSV to a published month.

It walks through the publication and recovery sequence as follows:

  1. Preflight  
                Take the batch lock, mark abandoned runs INTERRUPTED, start a
                RUNNING run, snapshot and hash the input, register its batch,
                and stop early for an already-published file (SKIPPED) or a
                different file for a published month (PERIOD_CONFLICT).

  2. Prepare    freeze code, configuration and schema identities for the run.

  3. Process    Run through each individual stage and do the "work".
                Ingest (raw + bronze), read_bronze (silver), aggregate (gold).
                Every stage writes under this run's own new prefix.

  4. Verify     Make sure that all the "work" done is correct.
                Reconcile the record counts, check every required output is
                present, read every uploaded object back and compare its
                SHA-256, then upload the run's manifest report.

  5. Commit     After the entire "work" portion of the pipeline has completed,
                commit that to the catalog.
                One catalog transaction: output manifest + publication pointer
                + run SUCCEEDED. 

  6. Recover    This can happen on any error - mark the run FAILED with a stable error code.
                Previous publications are untouched and uploaded objects stay for
                diagnosis but aren't selected by analyst views.
"""

from __future__ import annotations

import dataclasses
import fcntl
import hashlib
import json
import os
import re
import shutil
import subprocess
from contextlib import contextmanager
from datetime import date
from pathlib import Path

from airline_lake.catalog import Catalog, now_utc
from airline_lake.config import ProjectConfig
from airline_lake.context import OutputFile, RunContext, StageResult
from airline_lake.errors import (
    BatchLockedError,
    ConfigError,
    InputError,
    LakeError,
    PeriodConflictError,
    ReconciliationError,
    StorageError,
)
from airline_lake.gold import DATASETS as GOLD_DATASETS
from airline_lake.gold import aggregate
from airline_lake.identity import file_sha256, make_batch_id, new_run_id
from airline_lake.ingest import BRONZE_FILENAME, ingest
from airline_lake.silver import REFERENCE_FILES, SILVER_FILENAME, read_bronze
from airline_lake.storage import ObjectStore, raw_key, report_key

# All current stages implement the version-1 schema contract.
SCHEMA_VERSION = 1

# (layer, dataset) pairs a run must produce before it may be published.
REQUIRED_OUTPUTS = (
    [("raw", "flights"), ("bronze", "flights"), ("quarantine", "bronze_rejects"),
     ("silver", "flights"), ("quarantine", "silver_rejects")]
    + [("references", f"{kind}_labels") for kind in REFERENCE_FILES]
    + [("gold", dataset) for dataset in GOLD_DATASETS]
)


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


def config_hash(config: ProjectConfig) -> str:
    """Fingerprint of the settings and schema contract used by a run.

    The config only holds environment-variable names for credentials.
    """
    settings = json.dumps(dataclasses.asdict(config), default=str, sort_keys=True)
    digest = hashlib.sha256(settings.encode("utf-8"))
    try:
        digest.update(Path(config.source.schema).read_bytes())
    except OSError as exc:
        raise ConfigError(f"Cannot read schema {config.source.schema}: {exc}") from exc
    return digest.hexdigest()


def parse_period(period: str) -> tuple[int, int]:
    """'2024-01' -> (2024, 1). Anything else is an InputError (exit code 2)."""
    if not re.fullmatch(r"[0-9]{4}-[0-9]{2}", period or ""):
        raise InputError("Period must use YYYY-MM")
    year, month = map(int, period.split("-"))
    try:
        date(year, month, 1)
    except ValueError as exc:
        raise InputError("Period must contain a valid year and month") from exc
    return year, month


@contextmanager
def batch_lock(lock_path: Path):
    """Hold an exclusive OS lock for the whole batch.

    The operating system releases the lock if the process dies, so a crash
    won't leave a dead lock behind.
    """
    lock_path = Path(lock_path)
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    handle = open(lock_path, "a+")
    try:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise BatchLockedError(
                f"Another batch is already running (lock held on {lock_path})"
            ) from None
        handle.seek(0)
        handle.truncate()
        handle.write(f"{os.getpid()}\n")
        handle.flush()
        yield
    finally:
        handle.close()  # closing the file releases the lock


def run_batch(config: ProjectConfig, csv_path: Path, period: str) -> dict:
    """Process one monthly CSV and publish it, or explain why it was not published.

    Returns a JSON-ready dict with status SUCCEEDED or SKIPPED, the run and
    batch IDs, counts and the report location. Any failure raises a LakeError
    after the run has been marked FAILED in the catalog; the CLI turns it into
    the documented exit code.
    """
    year, month = parse_period(period)
    csv_path = Path(csv_path)
    if not csv_path.is_file():
        raise InputError(f"CSV file not found: {csv_path}")

    with batch_lock(config.catalog.lock_path):
        catalog = Catalog(config.catalog.path)
        try:
            interrupted = catalog.mark_interrupted_runs()
            return _run_locked(config, catalog, csv_path, period, year, month, interrupted)
        finally:
            catalog.close()


def _run_locked(
    config: ProjectConfig, catalog: Catalog, csv_path: Path,
    period: str, year: int, month: int, interrupted: int,
    ) -> dict:
    run_id = new_run_id()
    version = code_version()
    catalog.start_run(
        run_id, code_commit=version, config_hash=config_hash(config),
        schema_version=SCHEMA_VERSION,
    )
    started = now_utc()
    counts: dict[str, int] = {}
    work = config.runtime.temp_dir / run_id

    try:
        # 1. Preflight
        # Copy the input to a snapshot, and that is what gets hashed,
        # preserved in raw, and parsed, so later edits to the original file cannot change this run.
        snapshot = work / "input" / "source.csv"
        snapshot.parent.mkdir(parents=True, exist_ok=False)
        try:
            shutil.copyfile(csv_path, snapshot)
        except OSError as exc:
            raise InputError(f"Cannot read {csv_path}: {exc}") from exc
        sha = file_sha256(snapshot)
        batch_id = make_batch_id(config.source.id, sha)
        catalog.register_batch(
            batch_id, config.source.id, sha, period,
            raw_uri=raw_key(year, month, batch_id),
            original_name=csv_path.name, size_bytes=snapshot.stat().st_size,
        )
        catalog.link_batch(run_id, batch_id)

        published_batch = catalog.find_published_batch(config.source.id, period)
        if published_batch == batch_id:
            # Identical content is not loaded twice.
            catalog.skip_run(run_id)
            publication = catalog.get_publication(config.source.id, period)
            published_run = catalog.get_run(publication["run_id"])
            return {
                "status": "SKIPPED",
                "run_id": run_id,
                "batch_id": batch_id,
                "period": period,
                "message": f"This file is already published for {period}",
                "published_run_id": publication["run_id"],
                "published_utc": publication["committed_utc"],
                "counts": published_run["counts"],
                "report_uri": published_run["report_uri"],
            }
        if published_batch is not None:
            raise PeriodConflictError(
                f"A different file is already published for {period} "
                f"(batch {published_batch}). Please review; there is no automatic replacement."
            )

        # 2. Prepare
        context = RunContext(config, run_id, batch_id, year, month, version, SCHEMA_VERSION)

        # 3. Process
        catalog.set_stage(run_id, "ingest")
        bronze = ingest(context, snapshot)
        counts |= bronze.counts

        catalog.set_stage(run_id, "transform")
        silver = read_bronze(
            context, work / "bronze" / BRONZE_FILENAME, _find(bronze, "bronze", "flights")
        )
        counts |= silver.counts
        catalog.record_reference_hashes(run_id, silver.reference_hashes)

        catalog.set_stage(run_id, "aggregate")
        gold = aggregate(
            context, work / "silver" / SILVER_FILENAME, _find(silver, "silver", "flights")
        )
        counts |= gold.counts

        # 4. Verify
        catalog.set_stage(run_id, "verify")
        store = ObjectStore(config.storage)
        stages = [bronze, silver, gold]
        outputs = verify_outputs(store, stages, counts)
        if gold.reference_hashes != silver.reference_hashes:
            raise ReconciliationError("Gold and Silver disagree on reference versions")

        report = build_report(
            context, csv_path, sha, started, stages, outputs, counts, interrupted
        )
        report_path = work / "report" / "manifest.json"
        report_path.parent.mkdir(parents=True, exist_ok=False)
        report_path.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        report_object = report_key(run_id)
        info = store.put_file(report_path, report_object)
        outputs.append(OutputFile(
            layer="reports", dataset="manifest", key=report_object,
            sha256=info.sha256, size_bytes=info.size_bytes,
        ))

        # 5. Commit
        catalog.set_stage(run_id, "publish")
        catalog.publish_run(
            run_id, outputs, period, counts=counts,
            report_uri=report_object, schema_version=SCHEMA_VERSION,
        )
    except LakeError as exc:
        # 6. Recover
        catalog.fail_run(run_id, exc.code, counts or None)
        # Tack the run ID onto the message so the user can inspect the failed run.
        exc.args = (
            f"{exc} (run {run_id}; inspect with: python -m airline_lake status --run {run_id})",
        ) + exc.args[1:]
        raise
    except Exception as exc:
        catalog.fail_run(run_id, "UNEXPECTED", counts or None)
        raise LakeError(f"Unexpected {type(exc).__name__} in run {run_id}: {exc}") from exc

    return {
        "status": "SUCCEEDED",
        "run_id": run_id,
        "batch_id": batch_id,
        "period": period,
        "counts": counts,
        "reject_reasons": report["reject_reasons"],
        "has_rejects": report["has_rejects"],
        "warnings": report["warnings"],
        "report_uri": report_object,
        "outputs": {f"{f.layer}/{f.dataset}": f.key for f in outputs},
    }


def verify_outputs(
    store: ObjectStore, stages: list[StageResult], counts: dict[str, int]
) -> list[OutputFile]:
    """
    * The run-total equations add up (source -> bronze -> silver -> eligible/excluded).
    * Every required dataset is present exactly once and its row count matches.
    * Every uploaded object, read back from storage, has the SHA-256 that was previously recorded.
    Returns the de-duplicated output manifest.
    """
    c = counts
    equations = [
        ("source_records = bronze_records + parse_rejected_records",
         c["source_records"], c["bronze_records"] + c["parse_rejected_records"]),
        ("bronze_records = silver_records + rejected_silver_records",
         c["bronze_records"], c["silver_records"] + c["rejected_silver_records"]),
        ("silver_records = arrival_eligible_count + arrival_excluded_count",
         c["silver_records"], c["arrival_eligible_count"] + c["arrival_excluded_count"]),
    ]
    for label, left, right in equations:
        if left != right:
            raise ReconciliationError(f"Counts do not reconcile: {label} ({left} != {right})")
    if c["silver_records"] == 0:
        raise ReconciliationError("No accepted records which is an empty month")

    outputs: list[OutputFile] = []
    seen_keys: set[str] = set()
    for stage in stages:
        for output in stage.files:
            if output.key not in seen_keys:
                seen_keys.add(output.key)
                outputs.append(output)

    expected_rows = {
        ("bronze", "flights"): c["bronze_records"],
        ("quarantine", "bronze_rejects"): c["parse_rejected_records"],
        ("silver", "flights"): c["silver_records"],
        ("quarantine", "silver_rejects"): c["rejected_silver_records"],
        **{("gold", d): c[f"{d}_rows"] for d in GOLD_DATASETS},
    }
    for layer, dataset in REQUIRED_OUTPUTS:
        found = [f for f in outputs if (f.layer, f.dataset) == (layer, dataset)]
        if len(found) != 1:
            raise ReconciliationError(
                f"Expected exactly one {layer}/{dataset} output, found {len(found)}"
            )
        want = expected_rows.get((layer, dataset))
        if want is not None and found[0].row_count != want:
            raise ReconciliationError(
                f"{layer}/{dataset} has {found[0].row_count} rows, counts say {want}"
            )

    for output in outputs:
        stored = store.sha256(output.key)
        if stored != output.sha256:
            raise StorageError(
                f"{output.key} did not verify on read-back: "
                f"expected sha256 {output.sha256}, storage has {stored}"
            )
    return outputs


def build_report(
    context: RunContext, csv_path: Path, file_sha: str, started: str,
    stages: list[StageResult], outputs: list[OutputFile], counts: dict[str, int],
    interrupted: int,
) -> dict:
    """The run's manifest (reports/run=R/manifest.json), written before commit.

    It carries everything needed to trace a published number back to its
    source file and versions, plus the reject reasons so an
    analyst can judge how much coverage was lost).
    """
    bronze, silver, gold = stages
    warnings = bronze.warnings + silver.warnings + gold.warnings
    if interrupted:
        warnings.append(f"{interrupted} abandoned earlier run(s) were marked INTERRUPTED")
    return {
        "report_version": 1,
        "run_id": context.run_id,
        "batch_id": context.batch_id,
        "source_id": context.config.source.id,
        "period": f"{context.year:04d}-{context.month:02d}",
        "input": {"original_name": csv_path.name, "sha256": file_sha},
        "versions": {
            "code": context.code_version,
            "schema": context.schema_version,
            "schema_sha256": file_sha256(context.config.source.schema),
            "config_sha256": config_hash(context.config),
            "references": silver.reference_hashes,
        },
        "started_utc": started,
        "verified_utc": now_utc(),
        "counts": counts,
        "reject_reasons": {"bronze": bronze.reject_reasons, "silver": silver.reject_reasons},
        "has_rejects": bool(counts["parse_rejected_records"] or counts["rejected_silver_records"]),
        "warnings": warnings,
        "outputs": [
            {
                "layer": f.layer, "dataset": f.dataset, "key": f.key,
                "sha256": f.sha256, "bytes": f.size_bytes, "rows": f.row_count,
                "schema_version": context.schema_version,
            }
            for f in outputs
        ],
    }


def run_status(config: ProjectConfig, run_id: str) -> dict:
    """What the catalog knows about one run (the status command)."""
    catalog = Catalog(config.catalog.path)
    try:
        run = catalog.get_run(run_id)
    finally:
        catalog.close()
    if run is None:
        raise InputError(f"Unknown run ID: {run_id}")
    return run


def _find(result: StageResult, layer: str, dataset: str) -> OutputFile:
    """The descriptor object a stage hands to the next stage."""
    for output in result.files:
        if (output.layer, output.dataset) == (layer, dataset):
            return output
    raise ReconciliationError(f"{result.stage} stage returned no {layer}/{dataset} output")
