"""Keep the original CSV in Raw, then convert its schema columns to Bronze.

Bronze checks whether text can be read as the requested type. It keeps the
source column names and stores boolean flags as floats. Business rules, such
as checking the requested month or allowing only 0 and 1, belong in transform.

Rows that cannot be converted go into a JSONL quarantine file with their
original values and reasons. A broken CSV or invalid configuration stops the
run instead. Raw and any completed uploads may remain after a failure; this
module does not publish a successful run to the catalog.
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
from airline_lake.errors import (
    ConfigError,
    InputError,
    ReconciliationError,
    StorageError,
)
from airline_lake.identity import file_sha256, make_batch_id, make_record_id
from airline_lake.storage import (
    ObjectInfo,
    ObjectStore,
    layer_prefix,
    quarantine_key,
    raw_key,
)

BRONZE_TYPES = {
    "string": pa.string(),
    "integer": pa.int64(),
    "double": pa.float64(),
    "boolean": pa.float64(),  # Transform will decide which numbers are valid flags.
    "date": pa.date32(),
}

LINEAGE_FIELDS = ["batch_id", "run_id", "record_id"]
# We write one file per run. Each full buffer becomes a row group in this file.
BRONZE_FILENAME = "part-00001.parquet"


def ingest(context: RunContext, staged_csv: Path) -> StageResult:
    """Preserve Raw, build Bronze locally, then upload the completed outputs.

    The context supplies this run's IDs, settings, and output partition. The
    CSV must be a stable copy whose hash matches the context's batch ID.
    On success, return a Bronze result containing counts and verified file
    details, including the Raw file used to produce it.

    Errors stop the run. If every row is rejected, keep Raw and quarantine
    for investigation, but do not upload Bronze. For a retry, use a new run ID;
    an identical Raw file can be reused. Uploads are not one atomic operation,
    so a later failure can leave earlier uploads in Garage.
    """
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
    raw_result = StageResult(stage="raw")
    raw_file = upload_raw(store, context, staged_csv, local_hash, raw_result)

    output_dir = context.config.runtime.temp_dir / context.run_id / "bronze"
    result = write_bronze(context, staged_csv, fields, output_dir)

    # Another process could edit the input while we read it. Check again before
    # uploading derived files. This is a check, not a lock on the input file.
    if file_sha256(staged_csv) != local_hash:
        raise InputError("Input changed during Bronze processing; retry with a stable snapshot")

    result.files.append(raw_file)
    result.warnings.extend(raw_result.warnings)

    # Save rejection evidence even when there are no accepted rows.
    reject_key = quarantine_key(context.run_id, stage="bronze")
    reject_info = store.put_file(output_dir / "rejected.jsonl", reject_key)
    result.files.append(
        OutputFile(
            layer="quarantine",
            dataset="bronze_rejects",
            key=reject_key,
            sha256=reject_info.sha256,
            size_bytes=reject_info.size_bytes,
            row_count=result.counts["parse_rejected_records"],
        )
    )

    if result.counts["bronze_records"] == 0:
        raise InputError(
            f"All records were rejected; no Bronze file was uploaded. See {reject_key}"
        )

    prefix = layer_prefix("bronze", "flights", context.year, context.month, context.run_id)
    bronze_key = prefix + BRONZE_FILENAME
    bronze_info = store.put_file(output_dir / BRONZE_FILENAME, bronze_key)
    result.files.append(
        OutputFile(
            layer="bronze",
            dataset="flights",
            key=bronze_key,
            sha256=bronze_info.sha256,
            size_bytes=bronze_info.size_bytes,
            row_count=result.counts["bronze_records"],
        )
    )
    return result


def write_bronze(
    context: RunContext, csv_path: Path, fields: dict, output_dir: Path
) -> StageResult:
    """Read CSV rows and write local Parquet and quarantine files.

    Keep only schema columns in Parquet and add the three lineage IDs. Keep
    all original columns in quarantine so a rejected row can be investigated.
    Blank physical lines are skipped; a quoted multiline value is one record.

    Hold at most chunk_rows accepted rows in memory. Return counts and reject
    reasons after checking them against the completed Parquet file. This
    function does not contact Garage and can return zero accepted rows.

    The output directory must be new. Parsing, writing, or count failures
    raise an error; local files may remain for inspection. Retry in a new
    directory rather than overwriting a previous attempt.
    """
    header = check_header(csv_path, fields)
    chunk_rows = context.config.runtime.chunk_rows
    # bool is a subclass of int in Python, but True is not a useful chunk size.
    if type(chunk_rows) is not int or chunk_rows <= 0:
        raise ConfigError("chunk_rows must be a positive integer")

    arrow_schema = build_bronze_schema(fields).with_metadata(
        {
            "schema_version": str(context.schema_version),
            "source_id": context.config.source.id,
            "code_version": context.code_version,
        }
    )
    result = StageResult(stage="bronze")
    result.counts = {"source_records": 0, "bronze_records": 0, "parse_rejected_records": 0}
    selected = {field["source"] for field in fields.values()}
    extra = [name for name in header if name not in selected]
    absent = [field["source"] for field in fields.values() if field["source"] not in header]
    if extra:
        result.warnings.append(f"Columns excluded from Bronze: {', '.join(extra)}")
    if absent:
        result.warnings.append(f"Absent optional columns filled with null: {', '.join(absent)}")

    output_dir = Path(output_dir)
    buffer = []
    try:
        output_dir.mkdir(parents=True, exist_ok=False)
        bronze_path = output_dir / BRONZE_FILENAME
        rejected_path = output_dir / "rejected.jsonl"
        with (
            open(csv_path, encoding="utf-8-sig", newline="") as source,
            open(rejected_path, "x", encoding="utf-8", newline="\n") as rejected,
            pq.ParquetWriter(bronze_path, arrow_schema, compression="zstd") as writer,
        ):
            reader = csv.reader(source, strict=True)
            # check_header opened the file earlier. Catch a replacement or edit
            # between that check and this second read before mapping any values.
            current_header = [name.strip() for name in next(reader)]
            if current_header != header:
                raise InputError("CSV header changed while processing")

            for values in reader:
                if not values:
                    continue
                result.counts["source_records"] += 1
                ordinal = result.counts["source_records"]

                if len(values) != len(header):
                    # A list preserves every value when column names cannot be
                    # matched safely. zip() alone would silently drop values.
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
                        "reasons": reasons,
                    }
                    rejected.write(json.dumps(entry, ensure_ascii=False, allow_nan=False) + "\n")
                    # One bad row counts once, even if several columns failed.
                    result.counts["parse_rejected_records"] += 1
                    for reason in reasons:
                        result.reject_reasons[reason] = result.reject_reasons.get(reason, 0) + 1
                    continue

                buffer.append(converted)
                result.counts["bronze_records"] += 1
                if len(buffer) >= chunk_rows:
                    writer.write_table(pa.Table.from_pylist(buffer, schema=arrow_schema))
                    buffer.clear()

            # The last group may contain fewer rows than chunk_rows.
            if buffer:
                writer.write_table(pa.Table.from_pylist(buffer, schema=arrow_schema))

        # The writer must close first so Parquet's final row counts are available.
        parquet_rows = pq.ParquetFile(bronze_path).metadata.num_rows
    except (UnicodeDecodeError, csv.Error, StopIteration) as exc:
        raise InputError(
            "CSV could not be parsed completely; no complete counts are available"
        ) from exc
    except (OSError, pa.ArrowException) as exc:
        raise StorageError(f"Could not write Bronze stage files in {output_dir}") from exc

    counts = result.counts
    # Usually check_header catches this. Keep this guard because the input can
    # lose its data rows between the first check and the processing read.
    if counts["source_records"] == 0:
        raise InputError("CSV has no data records")
    if counts["source_records"] != counts["bronze_records"] + counts["parse_rejected_records"]:
        raise ReconciliationError("Source, Bronze, and rejected counts do not add up")
    if parquet_rows != counts["bronze_records"]:
        raise ReconciliationError("Parquet row count does not match the Bronze count")
    return result


def upload_raw(
    store: ObjectStore, context: RunContext, csv_path: Path, local_hash: str, result: StageResult
) -> OutputFile:
    """Upload unchanged CSV bytes, or verify and reuse an identical Raw object.

    Return its file details and add a reuse warning to the Raw result. If an
    existing object has different contents, stop rather than replace evidence.
    """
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


def load_schema(path: Path) -> dict:
    """Read YAML and return its checked fields mapping.

    Fail with ConfigError for an unreadable file, unsupported CSV settings,
    incomplete field definitions, or unusable column types/names. Check this
    before processing data so configuration mistakes are not row rejections.
    """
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
        raise ConfigError("The schema csv section is not a mapping")
    for name, expected in supported.items():
        if settings.get(name, expected) != expected:
            raise ConfigError(f"This CSV adapter requires {name}={expected}")

    fields = schema.get("fields")
    if not isinstance(fields, dict) or not fields:
        raise ConfigError("The schema needs a non-empty `fields` mapping")
    for field in fields.values():
        if not isinstance(field, dict):
            raise ConfigError("Each schema field must be a mapping")
        if not isinstance(field.get("source"), str) or not field["source"].strip():
            raise ConfigError("Each schema field needs a source name")
        if not isinstance(field.get("type"), str):
            raise ConfigError("Each schema field needs a type")
        if not isinstance(field.get("required", False), bool):
            raise ConfigError("Each schema field's required must be true or false")

    build_bronze_schema(fields)
    return fields


def check_header(csv_path: Path, fields: dict) -> list[str]:
    """Return trimmed column names after checking the CSV can be used.

    Require a header, at least one data record, unique names, and all required
    source columns. An absent optional column is allowed. Required describes
    the header here; blank cell values still become null in Bronze.
    """
    try:
        with open(csv_path, encoding="utf-8-sig", newline="") as handle:
            reader = csv.reader(handle, strict=True)
            header = next(reader, None)
            first_row = None
            # A blank physical line gives []. A row of empty cells still has
            # columns and is a real record, so it must not be skipped.
            for row in reader:
                if row:
                    first_row = row
                    break
    except (OSError, UnicodeDecodeError, csv.Error) as exc:
        raise InputError(f"Cannot read {csv_path}: {exc}") from exc

    if header is None or header == []:
        raise InputError(f"{csv_path} has no header")
    if first_row is None:
        raise InputError(f"{csv_path} has a header but no data rows")

    header = [name.strip() for name in header]
    if len(header) != len(set(header)):
        raise InputError("CSV has duplicate column names")
    required = [field["source"] for field in fields.values() if field.get("required")]
    missing = [name for name in required if name not in header]
    if missing:
        raise InputError(f"Missing required CSV columns: {', '.join(missing)}")
    return header


def build_bronze_schema(fields: dict) -> pa.Schema:
    """Map each configured source column to its Bronze storage type.

    Data columns allow nulls, including columns marked required in the CSV
    header. The three lineage IDs are non-null strings. Reject unsupported
    types, duplicate source names, and names reserved for the lineage IDs.
    """
    columns = []
    seen = set(LINEAGE_FIELDS)
    for field in fields.values():
        source = field["source"]
        field_type = field["type"]
        if field_type not in BRONZE_TYPES:
            raise ConfigError(f"Unsupported schema type: {field_type}")
        if source in seen:
            raise ConfigError(f"Repeated or reserved source column: {source}")
        seen.add(source)
        columns.append(pa.field(source, BRONZE_TYPES[field_type], nullable=True))

    for name in LINEAGE_FIELDS:
        columns.append(pa.field(name, pa.string(), nullable=False))
    return pa.schema(columns)


def convert_row(
    row: dict, fields: dict, context: RunContext, ordinal: int
) -> tuple[dict, list[str]]:
    """Convert selected columns and collect all conversion errors for one row.

    Return (converted_values, reasons). The caller must quarantine the whole
    row if reasons is non-empty. Configuration errors are allowed to stop the
    run. The ordinal is the original data-record position, including rejected
    records, so accepted record IDs can have gaps.
    """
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


def convert_value(value: str | None, field_type: str):
    """Convert one CSV value without deciding whether it makes business sense.

    Missing or whitespace-only values become null. Keep nonblank strings as
    supplied, including spaces and leading zeros. Trim dates and numbers
    before parsing. Bad values raise ValueError; unsupported types raise
    ConfigError. Numeric flags and nonfinite floats are left for transform.
    """
    if field_type not in BRONZE_TYPES:
        raise ConfigError(f"Unsupported schema type: {field_type}")
    if value is None or not value.strip():
        return None

    text = value.strip()
    if field_type == "string":
        return value
    if field_type == "date":
        converted = date.fromisoformat(text)
        # Python also accepts forms such as 20240103; our CSV contract does not.
        if converted.isoformat() != text:
            raise ValueError("Date must use YYYY-MM-DD")
        return converted
    if field_type == "integer":
        converted = int(text)
        # Python integers can grow larger than the int64 column in Parquet.
        if not -(2**63) <= converted < 2**63:
            raise ValueError("Integer doesn't fit in int64")
        return converted
    return float(text)  # double or boolean
