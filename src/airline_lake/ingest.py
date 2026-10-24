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
import json
from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import yaml

from airline_lake.context import OutputFile, RunContext, StageResult
from airline_lake.errors import ConfigError, InputError, StorageError, ReconciliationError
from airline_lake.identity import file_sha256, make_batch_id, make_record_id
from airline_lake.storage import ObjectInfo, ObjectStore, raw_key, quarantine_key, layer_prefix

BRONEZE_TYPES = {
    "string": pa.string(),
    "integer": pa.int64(),
    "double": pa.float64(),
    "boolean": pa.float64(),
    "date": pa.date32(),
}

LINEAGE_FIELDS = ["batch_id", "run_id", "record_id"]

def convert_value(value: str | None, field_type: str):
    """Convert text to a storage type, without applying any business rules."""
    if field_type not in BRONEZE_TYPES:
        raise ConfigError(f"Unsupported schema type: {field_type}")

    if value is None or not value.strip():
        return None

    text = value.strip()
    if field_type == "string":
        return value
    if field_type == "date":
        converted = date.fromisoformat(text)
        if converted.isoformat() != text:
            raise ValueError(f"Date must use YYYY-MM-DD")
        return converted
    if field_type == "integer":
        converted = int(text)
        if not -(2**63) <= converted < 2**63:
            raise ValueError(f"Integer doesn't fit in int64")
        return converted

    return float(text)  # double or boolean


def build_bronze_schema(fields: dict) -> pa.Schema:
    """Use source names for data columns, then add the 3 lineage columns."""
    columns = []
    seen = set(LINEAGE_FIELDS)

    for field in fields.values():
        source = field["source"]
        field_type = field["type"]
        if field_type not in BRONEZE_TYPES:
            raise ConfigError(f"Unsupported schema type: {field_type}")
        if source in seen:
            raise ConfigError(f"Repeated or reserved source column: {source}")
        seen.add(source)

        columns.append(pa.field(source, BRONEZE_TYPES[field_type], nullable=True))

    for name in LINEAGE_FIELDS:
        columns.append(pa.field(name, pa.string(), nullable=False))

    return pa.schema(columns)


def convert_row(row: dict, fields: dict, context: RunContext, ordinal: int) -> tuple[dict, list[str]]:
    """Return the converted values and every conversion reason for one row."""
    converted = {}
    reasons = []

    for field in fields.values():
        source = field["source"]
        try:
            converted[source] = convert_value(row.get(source), field["type"])
        except (ValueError, OverflowError):
            reasons.append(f"CAST_{source}")

    converted["batch_id"] = context.batch_id
    converted["run_id"] = context.run_id
    converted["record_id"] = make_record_id(context.batch_id, ordinal)

    return converted, reasons

def load_schema(path: Path) -> dict:
    """Read and check the CSV schema and return its `fields` mapping."""
    path = Path(path)

    try:
        schema = yaml.safe_load(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, yaml.YAMLError) as exc:
        raise ConfigError(f"Can't read schema {path}") from exc

    if not isinstance(schema, dict):
        raise ConfigError(f"The schema {path} is not a YAML mapping")

    settings = schema.get("csv", {})
    supported = {"encoding": "utf-8", "delimiter": ",", "header": True, "empty_is_null": True}

    if not isinstance(settings, dict):
        raise ConfigError(f"The schema csv section is not a mapping")
    for name, expected in supported.items():
        if settings.get(name, expected) != expected:
            raise ConfigError(f"This CSV adapter requires {name}={expected}")

    fields = schema.get("fields")
    if not isinstance(fields, dict) or not fields:
        raise ConfigError(f"The schema needs a non-empty `fields` mapping")

    for field in fields.values():
        if not isinstance(field, dict):
            raise ConfigError(f"Each schema field must be a mapping")
        if not isinstance(field.get("source"), str) or not field["source"].strip():
            raise ConfigError(f"Each schema field needs a source name")
        if not isinstance(field.get("type"), str):
            raise ConfigError(f"Each schema field needs a type")
        if not isinstance(field.get("required", False), bool):
            raise ConfigError(f"Each schema field's required must be true or false")

    build_bronze_schema(fields)
    return fields


def check_header(csv_path: Path, fields: dict) -> list[str]:
    """Return the CSV's column names; raise InputError if it cannot be used."""
    try:
        with open(csv_path, encoding="utf-8-sig", newline="") as handle:
            reader = csv.reader(handle, strict=True)
            header = next(reader, None)
            first_row = next((row for row in reader if row), None)
    except (OSError, UnicodeDecodeError, csv.Error) as exc:
        raise InputError(f"Cannot read {csv_path}: {exc}") from exc

    if not header:
        raise InputError(f"{csv_path} is empty")
    if first_row is None:
        raise InputError(f"{csv_path} has a header but no data rows")

    header = [name.strip() for name in header]
    if len(header) != len(set(header)):
        raise InputError(f"CSV has repeated column names: {header}")

    required = [field["source"] for field in fields.values() if field.get("required")]
    missing = [name for name in required if name not in header]
    if missing:
        raise InputError(f"{csv_path} is missing required column(s): {', '.join(missing)}"
            "Check the `source:` names in the schema file against the CSV's first line.")
    
    return header


def write_bronze(context: RunContext, csv_path: Path, fields: dict, output_dir: Path) -> StageResult:
    """Write local Bronze and quarantine files, don't contact Garage."""
    header = check_header(csv_path, fields)
    chunk_rows = context.config.runtime.chunk_rows
    if type(chunk_rows) is not int or chunk_rows <= 0:
        raise ConfigError("chunk_rows must be a positive integer")

    arrow_schema = build_bronze_schema(fields).with_metadata({
        "schema_version": str(context.schema_version),
        "source_id": context.config.source.id,
        "code_version": context.code_version})
    
    result = StageResult(stage="ingest")
    result.counts = {"source_records": 0, "bronze_records": 0, "parse_rejected_records": 0}
    selected = {field["source"] for field in fields.values()}
    extra = [name for name in header if name not in selected]
    absent = [field["source"] for field in fields.values() if field["source"] not in header]

    if extra:
        result.warnings.append(f"Columns kept only in Raw: {', '.join(extra)}")
    if absent:
        result.warnings.append(f"Absent optional columns filled with null: {', '.join(absent)}")

    output_dir = Path(output_dir)
    buffer = []

    try:
        output_dir.mkdir(parents=True, exist_ok=False)
        bronze_path = output_dir / "part-00001.parquet"
        rejected_path = output_dir / "rejected.jsonl"

        with (
            open(csv_path, encoding="utf-8-sig", newline="") as source,
            open(rejected_path, "x", encoding="utf-8", newline="\n") as rejected,
            pq.ParquetWriter(bronze_path, arrow_schema, compression="zstd") as writer):

            reader = csv.reader(source, strict=True)
            current_header = [name.strip() for name in next(reader)]
            if current_header != header:
                raise InputError("CSV header changed while processing")

            for values in reader:
                if not values:
                    continue
                result.counts["source_records"] += 1
                ordinal = result.counts["source_records"]

                if len(values) != len(header):
                    reasons = ["COLUMN_COUNT"]
                    original_values = values
                else:
                    original_values = dict(zip(header, values))
                    converted, reasons = convert_row(original_values, fields, context, ordinal)

                if reasons:
                    entry = {
                        "batch_id": context.batch_id,
                        "run_id": context.run_id,
                        "record_id": make_record_id(context.batch_id, ordinal),
                        "record_ordinal": ordinal,
                        "stage": "bronze",
                        "source_columns": header,
                        "original_values": original_values,
                        "reasons": reasons}
                    
                    rejected.write(json.dumps(entry, ensure_ascii=False, allow_nan=False) + "\n")
                    result.counts["parse_rejected_records"] += 1
                    for reason in reasons:
                        result.reject_reasons[reason] = result.reject_reasons.get(reason, 0) + 1
                    continue

                buffer.append(converted)
                result.counts["bronze_records"] += 1
                if len(buffer) >= chunk_rows:
                    writer.write_table(pa.Table.from_pylist(buffer, schema=arrow_schema))
                    buffer.clear()

            if buffer:
                writer.write_table(pa.Table.from_pylist(buffer, schema=arrow_schema))

    except (UnicodeDecodeError, csv.Error, StopIteration) as exc:
        raise InputError("CSV could not be parsed completely; no complete counts are available") from exc
    except (OSError, pa.ArrowException) as exc:
        raise StorageError(f"Could not write Bronze stage files in {output_dir}") from exc

    counts = result.counts
    if counts["source_records"] == 0:
        raise InputError("CSV has no data records")
    if counts["source_records"] != counts["bronze_records"] + counts["parse_rejected_records"]:
        raise ReconciliationError("Source, Bronze, and rejected counts do not add up")
    if pq.ParquetFile(bronze_path).metadata.num_rows != counts["bronze_records"]:
        raise ReconciliationError("Parquet row count does not match the Bronze count")

    return result


def ingest(context: RunContext, staged_csv: Path) -> StageResult:
    """Preserve Raw, create Bronze, and return verified object descriptors."""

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
    raw_result = StageResult(stage="ingest")
    raw_file = upload_raw(store, context, staged_csv, local_hash, raw_result)

    output_dir = context.config.runtime.temp_dir / context.run_id / "bronze"
    result = write_bronze(context, staged_csv, fields, output_dir)

    if file_sha256(staged_csv) != local_hash:
        raise InputError("Input file changed while processing, retry the run with a stable copy")

    result.files.append(raw_file)
    result.warnings.extend(raw_result.warnings)

    reject_key = quarantine_key(context.run_id, stage="bronze")
    reject_info = store.put_file(output_dir / "rejected.jsonl", reject_key)
    result.files.append(OutputFile(
        layer="quarantine",
        dataset="bronze_rejects",
        key=reject_key,
        sha256=reject_info.sha256,
        size_bytes=reject_info.size_bytes,
        row_count=result.counts["parse_rejected_records"]
    ))

    if result.counts["bronze_records"] == 0:
        raise InputError(f"All records were rejected, no Bronze file was created. See {reject_key}")

    prefix = layer_prefix("bronze", "flights", context.year, context.month, context.run_id)
    bronze_key = prefix + "part-00001.parquet"
    bronze_info = store.put_file(output_dir / "part-00001.parquet", bronze_key)
    result.files.append(OutputFile(
        layer="bronze",
        dataset="flights",
        key=bronze_key,
        sha256=bronze_info.sha256,
        size_bytes=bronze_info.size_bytes,
        row_count=result.counts["bronze_records"]
    ))

    return result


def upload_raw(store: ObjectStore, context: RunContext, csv_path: Path,
               local_hash: str, result: StageResult) -> OutputFile:
    """Preserve the input bytes, or verify an existing indentical Raw object."""

    key = raw_key(context.year, context.month, context.batch_id)
    existing = store.stat(key)

    if existing is None:
        info = store.put_file(csv_path, key)
    else:
        stored_hash = store.sha256(key)
        if stored_hash != local_hash:
            raise StorageError(f"{key} already exists but its contents differ from {csv_path}. "
                "Raw files are never replaced; investigate before re-running.")
        
        info = ObjectInfo(key=key, size_bytes=existing.size_bytes, sha256=stored_hash)
        result.warnings.append(f"Raw file already in Garage, reused {key}")

    return OutputFile(
        layer="raw",
        dataset="flights",
        key=key,
        sha256=info.sha256,
        size_bytes=info.size_bytes,
    )