"""Stage 1: keep the original file, then turn it into typed Parquet ("bronze").

  1. RAW    - upload the CSV to Garage exactly as it is. Never edited, ever.
              If we get anything wrong later, we can start again from this.
  2. BRONZE - read the CSV and write the same rows as Parquet, where every
              column has a real type (date, integer, true/false, number)
              instead of everything being text. Add batch_id / run_id /
              record_id to every row.
  Rows that cannot be converted (e.g. "abc" where a number belongs) go to the quarantine file with the reason.

Whole-file failures (raise InputError; nothing is published):
  * file missing, unreadable, or has no data rows
  * a required column from config/schemas/flights_v1.yml is absent
  * any flight_date falls outside the requested month
"""

from __future__ import annotations

import csv
from pathlib import Path
import yaml

from airline_lake.context import OutputFile, RunContext, StageResult
from airline_lake.errors import ConfigError, InputError, StorageError
from airline_lake.identity import file_sha256, make_batch_id
from airline_lake.storage import ObjectInfo, ObjectStore, raw_key


def ingest(context: RunContext, staged_csv: Path) -> StageResult:
    result = StageResult(stage="ingest")

    staged_csv = Path(staged_csv)
    if not staged_csv.is_file():
        raise InputError(f"Input file not found: {staged_csv}")

    fields = load_schema(context.config.source.schema)
    check_header(staged_csv, fields)

    local_hash = file_sha256(staged_csv)
    expected_batch = make_batch_id(context.config.source.id, local_hash)
    if expected_batch != context.batch_id:
        raise InputError(
            f"{staged_csv} does not match batch {context.batch_id}: "
            "the file changed after the run started, or the wrong file was passed"
        )
    
    store = ObjectStore(context.config.storage)
    result.files.append(upload_raw(store, context, staged_csv, local_hash, result))
    
    # Part 2 (bronze) continues here.
    return result


def load_schema(path: Path) -> dict:
    """Read the schema YAML and return its `fields` mapping."""
    path = Path(path)
    if not path.is_file():
        raise ConfigError(f"Schema file not found: {path}")
    try:
        schema = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    except yaml.YAMLError as exc:
        raise ConfigError(f"{path} is not valid YAML: {exc}") from exc
    fields = schema.get("fields")
    if not fields:
        raise ConfigError(f"{path} has no `fields` section")
    return fields


def check_header(csv_path: Path, fields: dict) -> list[str]:
    """Return the CSV's column names; raise InputError if it cannot be used."""
    try:
        with open(csv_path, encoding="utf-8-sig", newline="") as handle:
            reader = csv.reader(handle)
            header = next(reader, None)
            first_row = next(reader, None)
    except (OSError, UnicodeDecodeError, csv.Error) as exc:
        raise InputError(f"Cannot read {csv_path}: {exc}") from exc

    if header is None:
        raise InputError(f"{csv_path} is empty")
    if first_row is None:
        raise InputError(f"{csv_path} has a header but no data rows")

    present = {name.strip() for name in header}
    required = [f["source"] for f in fields.values() if f.get("required")]
    missing = [name for name in required if name not in present]
    if missing:
        raise InputError(
            f"{csv_path} is missing required column(s): {', '.join(missing)}. "
            "Check the `source:` names in the schema file against the CSV's first line."
        )
    return header


def upload_raw(store: ObjectStore, context: RunContext, csv_path: Path,
               local_hash: str, result: StageResult) -> OutputFile:
    key = raw_key(context.year, context.month, context.batch_id)
    existing = store.stat(key)

    if existing is None:
        info = store.put_file(csv_path, key)
    else:
        stored_hash = store.sha256(key)
        if stored_hash != local_hash:
            raise StorageError(
                f"{key} already exists but its contents differ from {csv_path}. "
                "Raw files are never replaced; investigate before re-running."
            )
        info = ObjectInfo(key=key, size_bytes=existing.size_bytes, sha256=stored_hash)
        result.warnings.append(f"Raw file already in Garage, reused {key}")

    return OutputFile(
        layer="raw",
        dataset="flights",
        key=key,
        sha256=info.sha256,
        size_bytes=info.size_bytes,
    )