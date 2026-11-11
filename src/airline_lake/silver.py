"""Turn typed Bronze flights into validated, labelled Silver flights.

Bronze already parsed the CSV values. Silver applies the business rules,
renames fields, joins local reference snapshots, and prepares rows for Gold.
The pipeline, not this module, decides when a complete run is published.
"""

from __future__ import annotations

import csv
import hashlib
import io
import json
import math
from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from airline_lake.context import OutputFile, RunContext, StageResult
from airline_lake.errors import (
    ConfigError,
    InputError,
    ReconciliationError,
    ReferenceError_,
    StorageError,
)
from airline_lake.identity import file_sha256
from airline_lake.ingest import build_bronze_schema, load_schema
from airline_lake.storage import ObjectStore, layer_prefix, quarantine_key

SILVER_FILENAME = "flights.parquet"
REFERENCE_FILES = {"carrier": "carriers.csv", "airport": "airports.csv"}

# One schema for every chunk, including chunks with no accepted rows or labels.
SILVER_SCHEMA = pa.schema(
    [
        pa.field("flight_date", pa.date32(), nullable=False),
        pa.field("carrier_id", pa.int64(), nullable=False),
        pa.field("origin_airport_id", pa.int64(), nullable=False),
        pa.field("dest_airport_id", pa.int64(), nullable=False),
        pa.field("flight_number", pa.string()),
        pa.field("cancelled", pa.bool_(), nullable=False),
        pa.field("diverted", pa.bool_(), nullable=False),
        pa.field("arr_delay_minutes", pa.float64()),
        pa.field("batch_id", pa.string(), nullable=False),
        pa.field("run_id", pa.string(), nullable=False),
        pa.field("record_id", pa.string(), nullable=False),
        pa.field("arrival_eligible", pa.bool_(), nullable=False),
        pa.field("carrier_name", pa.string()),
        pa.field("origin_airport_name", pa.string()),
        pa.field("dest_airport_name", pa.string()),
        pa.field("year", pa.int32(), nullable=False),
        pa.field("month", pa.int32(), nullable=False),
    ]
)


def read_bronze(context: RunContext, bronze_path: Path, bronze_output: OutputFile) -> StageResult:
    """Verify Bronze, build Silver locally, then upload the completed files.

    Pass the Bronze OutputFile returned by ingest(), even if the local file was
    downloaded from Garage. Its hash verifies the Parquet bytes. The batch ID
    still identifies the original CSV and must not be recalculated here.

    Return Silver/quarantine/reference descriptors, counts, and reference hashes.
    If every row is rejected, keep rejection evidence but do not upload Silver.
    A failed upload can leave earlier objects behind; publication is separate.
    """
    bronze_path = Path(bronze_path)
    if not bronze_path.is_file():
        raise InputError(f"Input file not found: {bronze_path}")
    if bronze_output.layer != "bronze" or bronze_output.dataset != "flights":
        raise InputError("Expected a Bronze flights output descriptor")

    original_hash = file_sha256(bronze_path)
    if (
        original_hash != bronze_output.sha256
        or bronze_path.stat().st_size != bronze_output.size_bytes
    ):
        raise InputError("Bronze file does not match its recorded checksum or size")

    output_dir = context.config.runtime.temp_dir / context.run_id / "silver"
    result = write_silver(context, output_dir, bronze_path)
    if file_sha256(bronze_path) != original_hash:
        raise InputError("Bronze input changed during Silver processing")
    if bronze_output.row_count is not None:
        if result.counts["bronze_records"] != bronze_output.row_count:
            raise ReconciliationError("Bronze row count does not match its output descriptor")

    store = ObjectStore(context.config.storage)
    # Keep the exact small reference snapshots used for this run available for replay.
    for kind, filename in REFERENCE_FILES.items():
        snapshot = output_dir / "references" / filename
        result.files.append(
            upload_reference(store, kind, snapshot, result.reference_hashes[filename])
        )

    reject_key = quarantine_key(context.run_id, stage="silver")
    info = store.put_file(output_dir / "rejected.jsonl", reject_key)
    result.files.append(
        OutputFile(
            layer="quarantine",
            dataset="silver_rejects",
            key=reject_key,
            sha256=info.sha256,
            size_bytes=info.size_bytes,
            row_count=result.counts["rejected_silver_records"],
        )
    )
    if result.counts["silver_records"] == 0:
        raise InputError(
            f"All records were rejected; no Silver file was uploaded. See {reject_key}"
        )

    key = layer_prefix("silver", "flights", context.year, context.month, context.run_id)
    key += SILVER_FILENAME
    info = store.put_file(output_dir / SILVER_FILENAME, key)
    result.files.append(
        OutputFile(
            layer="silver",
            dataset="flights",
            key=key,
            sha256=info.sha256,
            size_bytes=info.size_bytes,
            row_count=result.counts["silver_records"],
        )
    )
    return result


def write_silver(context: RunContext, output_dir: Path, bronze_path: Path) -> StageResult:
    """Write local Silver and quarantine files without contacting Garage.

    Read Bronze in chunks, validate each row once, and keep all rejection reasons.
    Missing reference labels do not remove flights. Return counts only after the
    completed Parquet file has been checked. An all-rejected input can return a
    zero-row result here; read_bronze() handles uploading its rejection evidence.

    Use a fresh output directory for each attempt. On failure, partial local
    files remain for inspection and must not be published or reused.
    """
    chunk_rows = context.config.runtime.chunk_rows
    if type(chunk_rows) is not int or chunk_rows <= 0:
        raise ConfigError("chunk_rows must be a positive integer")
    if not 1 <= context.month <= 12:
        raise ConfigError("The requested month must be between 1 and 12")

    expected_schema = build_bronze_schema(load_schema(context.config.source.schema))
    output_dir = Path(output_dir)
    result = StageResult(stage="silver")
    result.counts = {
        "bronze_records": 0,
        "silver_records": 0,
        "rejected_silver_records": 0,
        "arrival_eligible_count": 0,
        "arrival_excluded_count": 0,
        "unmatched_carrier_records": 0,
        "unmatched_origin_airport_records": 0,
        "unmatched_dest_airport_records": 0,
    }
    try:
        output_dir.mkdir(parents=True, exist_ok=False)
        references_dir = output_dir / "references"
        references_dir.mkdir()
        lookups = {}
        for kind, filename in REFERENCE_FILES.items():
            source = context.config.source.reference_dir / filename
            lookups[kind], digest = load_reference(source, references_dir / filename)
            result.reference_hashes[filename] = digest

        schema = SILVER_SCHEMA.with_metadata(
            {
                "schema_version": str(context.schema_version),
                "source_id": context.config.source.id,
                "code_version": context.code_version,
                "reference_hashes": json.dumps(result.reference_hashes, sort_keys=True),
            }
        )
        silver_path = output_dir / SILVER_FILENAME
        with pq.ParquetFile(bronze_path) as bronze_file:
            if not bronze_file.schema_arrow.equals(expected_schema, check_metadata=False):
                raise InputError("Bronze columns or types do not match the configured schema")
            metadata = bronze_file.schema_arrow.metadata or {}
            if metadata.get(b"source_id") != context.config.source.id.encode():
                raise InputError("Bronze source metadata does not match this run")
            if metadata.get(b"schema_version") != str(context.schema_version).encode():
                raise InputError("Bronze schema version does not match this run")

            with (
                pq.ParquetWriter(silver_path, schema, compression="zstd") as writer,
                open(output_dir / "rejected.jsonl", "x", encoding="utf-8") as rejected,
            ):
                previous_ordinal = 0
                for batch in bronze_file.iter_batches(batch_size=chunk_rows):
                    table = pa.Table.from_batches([batch])
                    good_table, bad_rows = validate_table(table, context)
                    result.counts["bronze_records"] += table.num_rows

                    # Bronze IDs may have gaps, but must keep their original order.
                    for record_id in table["record_id"].to_pylist():
                        ordinal = int(record_id.rsplit(":", 1)[1])
                        if ordinal <= previous_ordinal:
                            raise InputError("Bronze record IDs are repeated or out of order")
                        previous_ordinal = ordinal

                    for row, reasons in bad_rows:
                        entry = {
                            "batch_id": context.batch_id,
                            "run_id": context.run_id,
                            "record_id": row["record_id"],
                            "record_ordinal": int(row["record_id"].rsplit(":", 1)[1]),
                            "stage": "silver",
                            "row": json_values(row),
                            "reasons": reasons,
                        }
                        rejected.write(
                            json.dumps(entry, ensure_ascii=False, allow_nan=False) + "\n"
                        )
                        result.counts["rejected_silver_records"] += 1
                        for reason in reasons:
                            result.reject_reasons[reason] = result.reject_reasons.get(reason, 0) + 1

                    labelled = add_labels(
                        good_table, schema, lookups["carrier"], lookups["airport"]
                    )
                    if labelled.num_rows != good_table.num_rows:
                        raise ReconciliationError("Reference joins changed the accepted row count")
                    if labelled.num_rows:
                        writer.write_table(labelled)
                    result.counts["silver_records"] += labelled.num_rows
                    result.counts["arrival_eligible_count"] += sum(
                        labelled["arrival_eligible"].to_pylist()
                    )
                    for column, count_name in (
                        ("carrier_name", "unmatched_carrier_records"),
                        ("origin_airport_name", "unmatched_origin_airport_records"),
                        ("dest_airport_name", "unmatched_dest_airport_records"),
                    ):
                        result.counts[count_name] += labelled[column].null_count

        with pq.ParquetFile(silver_path) as saved:
            written_rows = saved.metadata.num_rows
    except (OSError, pa.ArrowException) as exc:
        raise StorageError(f"Could not read/write Silver stage files in {output_dir}") from exc

    counts = result.counts
    if counts["bronze_records"] == 0:
        raise InputError("Bronze file has no data records")
    if counts["bronze_records"] != counts["silver_records"] + counts["rejected_silver_records"]:
        raise ReconciliationError("Bronze, Silver, and rejected counts do not add up")
    if written_rows != counts["silver_records"]:
        raise ReconciliationError("Parquet row count does not match the Silver count")
    counts["arrival_excluded_count"] = counts["silver_records"] - counts["arrival_eligible_count"]
    for name in (
        "unmatched_carrier_records",
        "unmatched_origin_airport_records",
        "unmatched_dest_airport_records",
    ):
        if counts[name]:
            result.warnings.append(f"{name}: {counts[name]} (flights kept with null labels)")
    return result


def validate_table(table: pa.Table, context: RunContext) -> tuple[pa.Table, list]:
    """Split one chunk into accepted rows and (row, reasons) rejection pairs.

    A small row loop keeps validation and reason reporting in the same place.
    It also avoids nullable Arrow masks silently dropping records from both sides.
    """
    good_rows = []
    bad_rows = []
    for row in table.to_pylist():
        reasons = find_reason(row, context)
        if reasons:
            bad_rows.append((row, reasons))
        else:
            good_rows.append(row)
    return pa.Table.from_pylist(good_rows, schema=table.schema), bad_rows


def find_reason(row: dict, context: RunContext) -> list[str]:
    """Return business-rule failures; wrong lineage or period stops the file.

    Null delay is allowed. It means this flight cannot contribute to arrival
    metrics, not that we know it never arrived. Negative delays mean early arrivals.
    """
    if row.get("batch_id") != context.batch_id or row.get("run_id") != context.run_id:
        raise InputError("Bronze row lineage does not match this batch and run")
    record_id = row.get("record_id")
    prefix = context.batch_id + ":"
    if not isinstance(record_id, str) or not record_id.startswith(prefix):
        raise InputError("Bronze record_id does not match this batch")
    suffix = record_id[len(prefix) :]
    if not suffix.isdecimal() or int(suffix) < 1 or suffix != str(int(suffix)):
        raise InputError("Bronze record_id must end with its positive record position")

    reasons = []
    flight_date = row.get("FlightDate")
    if not isinstance(flight_date, date):
        reasons.append("MISSING_FLIGHT_DATE")
    elif (flight_date.year, flight_date.month) != (context.year, context.month):
        # The design document treats this as the wrong monthly file, not a row reject.
        raise InputError(
            f"Flight date {flight_date} is outside {context.year:04d}-{context.month:02d}"
        )

    for field in ("DOT_ID_Reporting_Airline", "OriginAirportID", "DestAirportID"):
        value = row.get(field)
        if type(value) is not int or value <= 0:
            reasons.append(f"INVALID_{field}")
    for field in ("Cancelled", "Diverted"):
        if row.get(field) not in (0, 1):
            reasons.append(f"INVALID_{field}")
    delay = row.get("ArrDelay")
    if delay is not None and not math.isfinite(delay):
        reasons.append("NONFINITE_ArrDelay")
    return reasons


def add_labels(
    table: pa.Table, schema: pa.Schema, carrier_pairs: dict, airport_pairs: dict
) -> pa.Table:
    """Rename accepted fields, add labels, and derive the fields Gold will use.

    Lookups are loaded once per run. An unknown ID gets a null label while the
    flight and its ID stay in Silver. Do not filter or deduplicate rows here.
    """
    rows = []
    for row in table.to_pylist():
        cancelled = row["Cancelled"] == 1
        diverted = row["Diverted"] == 1
        delay = row["ArrDelay"]
        flight_date = row["FlightDate"]
        rows.append(
            {
                "flight_date": flight_date,
                "carrier_id": row["DOT_ID_Reporting_Airline"],
                "origin_airport_id": row["OriginAirportID"],
                "dest_airport_id": row["DestAirportID"],
                "flight_number": row["Flight_Number_Reporting_Airline"],
                "cancelled": cancelled,
                "diverted": diverted,
                "arr_delay_minutes": delay,
                "batch_id": row["batch_id"],
                "run_id": row["run_id"],
                "record_id": row["record_id"],
                # Late arrivals still belong in the denominator of arrival statistics.
                "arrival_eligible": not cancelled and not diverted and delay is not None,
                "carrier_name": carrier_pairs.get(row["DOT_ID_Reporting_Airline"]),
                "origin_airport_name": airport_pairs.get(row["OriginAirportID"]),
                "dest_airport_name": airport_pairs.get(row["DestAirportID"]),
                "year": flight_date.year,
                "month": flight_date.month,
            }
        )
    return pa.Table.from_pylist(rows, schema=schema)


def load_reference(path: Path, snapshot_path: Path) -> tuple[dict, str]:
    """Read one small Code/Description CSV and freeze the exact bytes used.

    Accept UTF-8 (with or without BOM) and Windows-1252 BTS exports. Missing
    files, empty lookups, invalid IDs, and duplicate IDs stop the run. Using
    integers as keys makes them match Bronze's typed IDs.
    """
    try:
        data = Path(path).read_bytes()
        try:
            text = data.decode("utf-8-sig")
        except UnicodeDecodeError:
            text = data.decode("cp1252")
        reader = csv.DictReader(io.StringIO(text, newline=""), strict=True)
        headers = reader.fieldnames or []
        if len(headers) != len(set(headers)) or not {"Code", "Description"}.issubset(headers):
            raise ReferenceError_(f"{path} needs unique Code and Description headers")
        pairs = {}
        for row in reader:
            if None in row or row.get("Code") is None or row.get("Description") is None:
                raise ReferenceError_(f"Malformed reference row in {path}")
            code = int(row["Code"])
            label = row["Description"].strip()
            if code <= 0 or not label:
                raise ReferenceError_(f"Reference IDs must be positive and labels nonblank: {path}")
            if code in pairs:
                raise ReferenceError_(f"Duplicate reference ID {code} in {path}")
            pairs[code] = label
        if not pairs:
            raise ReferenceError_(f"Reference file has no rows: {path}")
    except (OSError, UnicodeError, ValueError, csv.Error) as exc:
        raise ReferenceError_(f"Cannot read reference CSV {path}: {exc}") from exc

    # Parse and hash the same bytes so the recorded version matches the lookup.
    snapshot_path.write_bytes(data)
    return pairs, hashlib.sha256(data).hexdigest()


def json_values(row: dict) -> dict:
    """Keep rejection evidence valid JSON, including dates and nonfinite delays."""
    values = {}
    for name, value in row.items():
        if isinstance(value, date):
            value = value.isoformat()
        elif isinstance(value, float) and not math.isfinite(value):
            # JSON has no numeric NaN/Infinity. Keep their readable text as evidence.
            value = str(value)
        values[name] = value
    return values


def reference_key(kind: str, digest: str) -> str:
    """A reference snapshot is identified by its contents, so runs can reuse it."""
    return f"references/kind={kind}/version={digest}/source.csv"


def upload_reference(store: ObjectStore, kind: str, path: Path, digest: str) -> OutputFile:
    """Preserve a reference snapshot, or verify an identical existing object."""
    key = reference_key(kind, digest)
    if store.stat(key) is None:
        info = store.put_file(path, key)
        if info.sha256 != digest:
            raise StorageError(f"Reference snapshot changed before upload: {path}")
    else:
        if store.sha256(key) != digest:
            raise StorageError(f"Stored reference snapshot has different contents: {key}")
    return OutputFile(
        layer="references",
        dataset=f"{kind}_labels",
        key=key,
        sha256=digest,
        size_bytes=path.stat().st_size,
    )