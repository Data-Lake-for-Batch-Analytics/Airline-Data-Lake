'''
General plan:
1. Ingest the Parquet file using PyArrow
2. Verify the batch and file
3. Perform validation and standardization row by row, inspecting each column separately using Pandas and a new schema to add the excess fields.
4. Use the reference labels and add to the rows accordingly based on IDs.
    4a. Use a mock static object as a cache to retrieve previously seen ID-Label pairs faster.
5. Save the validated rows into a data structure and the rejected row into a jsonl file with the rejection reason
6. Export the structure as a Parquet file with Pandas as well as the rejections jsonl file.

Current status:
Methods only work with 1 row at a time. Validation is overall done
Needs work: Bronze ingestion, adding labels with returning the full row, write_silver()
'''

# Copied from ingest.py, remove libraries as needed
from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import yaml

from urllib.request import urlopen
import csv
import json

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

SILVER_FILENAME = "part-0002.parquet"

def read_bronze(context: RunContext, bronze_path: Path) -> StageResult:
    bronze_path = Path(bronze_path)
    if not bronze_path.is_file():
        raise InputError(f"Input file not found: {bronze_path}")

    local_hash = file_sha256(bronze_path)
    expected_batch = make_batch_id(context.config.source.id, local_hash)
    if expected_batch != context.batch_id:
        raise InputError(
            f"{bronze_path} does not match batch {context.batch_id}: "
            "the file changed after the run started, or the wrong file was passed"
        )
    store = ObjectStore(context.config.storage)
    output_dir = context.config.runtime.temp_dir / context.run_id / "silver"

    if file_sha256(bronze_path) != local_hash:
        raise InputError("Input changed during Bronze processing; retry with a stable snapshot")

    result = write_silver(context, output_dir, bronze_path)

    return result

def validate_row(row: dict) -> tuple[bool, str]:
    """
    Validate a single row of data.
    Returns a tuple (is_valid, reason) where is_valid is True if the row is valid,
    and reason is a string explaining why the row is invalid (or empty if valid).
    """
    failed_checks = 0
    reasons = []
    # Check 1: Ensure required fields are present
    required_fields = ["DOT_ID_Reporting_Airline", "OriginAirportID", "DestAirportID", "FlightDate", "batch_id", "run_id", "record_id"]
    for field in required_fields:
        if field not in row or row[field] is None:
            failed_checks += 1
            reasons.append(f"Missing required field: {field}")

    # Check 2: Validate FlightDate format (YYYY-MM-DD)
    try:
        date.fromisoformat(row["FlightDate"])
    except ValueError:
        failed_checks += 1
        reasons.append("Invalid FlightDate format; expected YYYY-MM-DD")

    # Check 3: Validate that IDs are positive integers
    id_fields = ["OriginAirportID", "DestAirportID", "DOT_ID_Reporting_Airline"]
    for field in id_fields:
        if not isinstance(row[field], int) or row[field] <= 0:
            failed_checks += 1
            reasons.append(f"Invalid ID in field {field}; expected a positive integer")

    # Check 4: Validate the boolean columns
    boolean_fields = ["Cancelled", "Diverted"]
    for field in boolean_fields:
        if not isinstance(row[field], bool):
            failed_checks += 1
            reasons.append(f"Invalid boolean value in field {field}; expected 0 or 1")

    return failed_checks == 0, reasons
  
def add_labels(context: RunContext, df: pa.Table) -> pa.Table:
    '''
    To make retrieval faster when encountering a previously seen ID-label pair, a static object is used for caching. 
    The related label csvs are also only read once and stored as a static object.

    PyArrow tables are immutable, so a row can't be added to it.
    To make an updated table, a new table is created with the new row added to it.
    1. Convert the PyArrow table into a dictionary
    2. Add the new row to the dictionary
    3. Convert the dictionary back into a PyArrow table
    '''
    if not add_labels.cachePairs:
        add_labels.carrier_pairs = {}
        add_labels.airport_pairs = {}
        with open("silver.py/../data/reference/label_refs.md", 'r') as f:
            labels = f.read().splitlines()
        carrier_url = labels[0].strip()
        airport_url = labels[1].strip()
        with urlopen(carrier_url) as carrier_read, urlopen(airport_url) as airport_read:
            carrier_page = (line.decode("utf-8") for line in carrier_read)
            airport_page = (line.decode("utf-8") for line in airport_read)
        add_labels.carrier_refs = csv.DictReader(carrier_page)
        add_labels.airport_refs = csv.DictReader(airport_page)

    silver_rows = []

    carrier_label = None
    origin_label = None
    dest_label = None

    if df["DOT_ID_Reporting_Airline"] not in add_labels.carrier_pairs:
        carrier_label = add_labels.carrier_refs.get(df["DOT_ID_Reporting_Airline"])
        add_labels.carrier_pairs[df["DOT_ID_Reporting_Airline"]] = carrier_label
    else:
        carrier_label = add_labels.carrier_pairs[df["DOT_ID_Reporting_Airline"]]

    if df["OriginAirportID"] not in add_labels.airport_pairs:
        origin_label = add_labels.airport_refs.get(df["OriginAirportID"])
        add_labels.airport_pairs[df["OriginAirportID"]] = origin_label
    else:
        origin_label = add_labels.airport_pairs[df["OriginAirportID"]]

    if df["DestAirportID"] not in add_labels.airport_pairs:
        dest_label = add_labels.airport_refs.get(df["DestAirportID"])
        add_labels.airport_pairs[df["DestAirportID"]] = dest_label
    else:
        dest_label = add_labels.airport_pairs[df["DestAirportID"]]

    

def write_silver(context: RunContext, output_dir: Path, bronze_path: Path) -> StageResult:
    output_dir.mkdir(parents=True, exist_ok=True)
    silver_path = output_dir / SILVER_FILENAME
    rejected_path = output_dir / "rejected.jsonl"

    bronze_file = pq.ParquetFile(bronze_path)
    silver_writer = pq.ParquetWriter(silver_path, bronze_file.schema)
    row_count = 0

    # For current state, each method handles 1 row at a time, so the batch size is set to 1.
    for batch in bronze_file.iter_batches(batch_size=1):
        df = pa.Table.from_batches([batch])
        validation, reason = validate_row(df.to_pydict())
        if not validation:
            with open(rejected_path, "a", encoding="utf-8") as f:
                entry = {
                    "batch_id": context.batch_id,
                    "run_id": context.run_id,
                    "record_id": make_record_id(context.batch_id, row_count + 1),
                    "stage": "silver",
                    "row": df.to_pydict(),
                    "reason": reason
                }
                f.write(json.dumps(entry) + "\n")
                continue
        df = add_labels(context, df)
        silver_writer.write_table(df)
        row_count += 1

    silver_writer.close()
    sha256 = file_sha256(silver_path)
    size_bytes = silver_path.stat().st_size
    row_count = bronze_file.metadata.num_rows

    output_file = OutputFile(
        layer="silver",
        dataset="flights",
        key=str(silver_path),
        sha256=sha256,
        size_bytes=size_bytes,
        row_count=row_count,
    )

    return StageResult(
        stage="silver",
        files=[output_file],
        counts={"silver_records": row_count},
    )