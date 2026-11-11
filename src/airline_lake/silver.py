'''
General plan:
1. Ingest the Parquet file using PyArrow
2. Verify the batch and file
3. Perform validation and standardization, inspecting each column for rule conformation.
4. Use the reference labels and add to the rows accordingly based on IDs for carriers and airports.
5a. Save the validated rows into a Parquet file with their labels and entry types
5b. Save the rejected rows along with all reasons for rejection.
'''

# Copied from ingest.py, remove libraries as needed
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pyarrow.compute as pc

from urllib.request import urlopen
import csv
import json

from airline_lake.context import OutputFile, RunContext, StageResult
from airline_lake.errors import InputError, StorageError
from airline_lake.identity import file_sha256, make_batch_id
from airline_lake.storage import (
    ObjectStore,
    layer_prefix,
    quarantine_key,
)
from datetime import datetime

SILVER_FILENAME = "part-00002.parquet"

def read_bronze(context: RunContext, bronze_path: Path) -> StageResult:
    '''
    This simply ensures the bronze path is secure. It reads the bronze path and makes sure the file is found and within the right batch.
    Similar to the injestion of the raw and bronze stages, errors end the function early. There is also a check for if every row was rejected.
    '''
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

    result = write_silver(context, output_dir, bronze_path)

    if file_sha256(bronze_path) != local_hash:
        raise InputError("Input changed during Silver processing; retry with a stable snapshot")

    reject_key = quarantine_key(context.run_id, stage="silver")
    reject_info = store.put_file(output_dir / "rejected.jsonl", reject_key)
    result.files.append(
        OutputFile(
            layer="quarantine",
            dataset="silver_rejects",
            key=reject_key,
            sha256=reject_info.sha256,
            size_bytes=reject_info.size_bytes,
            row_count=result.counts["rejected_silver_records"],
        )
    )

    if result.counts["silver_records"] == 0:
        raise InputError(
            f"All records were rejected; no Silver file was uploaded. See {reject_key}"
        )

    prefix = layer_prefix("silver", "flights", context.year, context.month, context.run_id)
    silver_key = prefix + SILVER_FILENAME
    silver_info = store.put_file(output_dir / SILVER_FILENAME, silver_key)

    output_file = OutputFile(
        layer="silver",
        dataset="flights",
        key=silver_key,
        sha256=silver_info.sha256,
        size_bytes=silver_info.size_bytes,
        row_count=result.counts["silver_records"],
    )
    result.files.append(output_file)

    return result

def find_reason(row: dict) -> list[str]:
    """
    Takes in the table of bad rows and finds the reason(s) each row is there. 
    Returns a list of reasons, going through the same checks as the validation method.
    """
    reasons = []
    # Check 1: Ensure required fields are present
    required_fields = ["DOT_ID_Reporting_Airline", "OriginAirportID", "DestAirportID", "FlightDate", "batch_id", "run_id", "record_id"]
    for field in required_fields:
        if field not in row or row[field] in [None, ""]:
            reasons.append(f"Missing required field: {field}")

    # Check 2: Validate FlightDate format (YYYY-MM-DD) (doesn't do anything)
    if not row["FlightDate"]:
        reasons.append(f"Missing or invalid date: {row["FlightDate"]}")

    # Check 3: Validate that IDs are positive integers
    id_fields = ["OriginAirportID", "DestAirportID", "DOT_ID_Reporting_Airline"]
    for field in id_fields:
        if not isinstance(row[field], int) or row[field] <= 0:
            reasons.append(f"Invalid ID in field {field}; expected a positive integer")

    # Check 4: Validate the boolean columns
    boolean_fields = ["Cancelled", "Diverted"]
    for field in boolean_fields:
        if row[field] not in (0, 1):
            reasons.append(f"Invalid boolean value in field {field}; expected 0 or 1")

    if not row["Cancelled"] and not row["Diverted"] and row["ArrDelay"] is None:
        reasons.append("Flight wasn't cancelled or diverted, but never arrived")

    return reasons
  
def validate_table(table: pa.Table) -> tuple[pa.Table, list]:
    """
    Validate a PyArrow table.
    Returns a tuple (valid_table, invalid_table) where valid_table contains the valid rows,
    and invalid_table contains the invalid rows as a list of dictionaries.
    """

    # Check 1: Ensure required fields are present
    required_fields = ["DOT_ID_Reporting_Airline", "OriginAirportID", "DestAirportID", "FlightDate", "batch_id", "run_id", "record_id"]
    field_check = pc.is_valid(table[required_fields[0]]).combine_chunks()
    for i in range(1, len(required_fields)):
        valid_field = pc.is_valid(table[required_fields[i]]).combine_chunks()
        field_check = pc.and_(field_check, pc.is_valid(table[required_fields[i]]))

    # Check 2: Validate FlightDate format (YYYY-MM-DD) (doesn't do anything)
    flight_date_check = pc.is_valid(table["FlightDate"])

    # Check 3: Validate that IDs are positive integers
    id_fields = ["OriginAirportID", "DestAirportID", "DOT_ID_Reporting_Airline"]
    id_checks = []
    for field in id_fields:
        is_valid_id = pc.is_valid(table[field])
        is_positive = pc.greater(table[field], 0)
        valid_id_check = pc.and_(is_valid_id, is_positive)
        id_checks.append(valid_id_check)

    # Check 4: Validate the boolean columns
    boolean_fields = ["Cancelled", "Diverted"]
    boolean_checks = [pc.is_in(table[field], pa.array([0.00, 1.00])) for field in boolean_fields]

    # Check 5: Ensure the flight exclusively either arrived or was cancelled/diverted
    not_cancelled = pc.equal(table["Cancelled"], 0.00)
    not_diverted = pc.equal(table["Diverted"], 0.00)

    arrived = pc.and_(not_cancelled, not_diverted)
    valid_delay = pc.is_valid(table["ArrDelay"])
    double_check = [pc.or_(pc.invert(arrived), valid_delay)]

    # Filter out the rows that failed at least 1 check and make a separate PyArrow table for them along with the reason for rejection
    all_checks = [field_check, flight_date_check] + id_checks + boolean_checks + double_check
    valid_rows_check = all_checks[0]
    for check in all_checks[1:]:
        valid_rows_check = pc.and_(valid_rows_check, check)
    valid_rows_check = pc.fill_null(valid_rows_check, False)
    invalid_rows_check = pc.invert(valid_rows_check)

    good_rows = table.filter(valid_rows_check)
    bad_rows = table.filter(invalid_rows_check)

    return good_rows, bad_rows.to_pylist()

def add_labels(df: pa.Table, table_schema: pa.Schema) -> pa.Table:
    '''
    This takes in the table of good rows and add the specific labels as well as doing type conversions for the boolean columns.
    The quickest way to retrieve the ID-label pairs from the associated CSV is to only retrieve said CSV once.
    PyArrow tables are immutable, so a row can't be added to it.
    1. Convert the PyArrow table into a list of dictionaries.
    For each row in the table:
        2. Check for the ID-label pairs in the cache (return None if not found)
        3. Convert "cancelled" and "diverted" into Booleans
        4. Add the updated entry with canonical names into a list as a dictionary
    5. Convert the updated list back into a PyArrow table and return it
    '''
    add_labels.carrier_pairs = {}
    labels_root = Path(__file__).resolve().parent.parent.parent
    labels_path = labels_root / "data" / "reference" / "label_refs.md"
    if not add_labels.carrier_pairs:
        with open(labels_path, 'r') as f:
            labels = f.read().splitlines()
        carrier_url = labels[0].strip().split(' ')[-1]
        airport_url = labels[1].strip().split(' ')[-1]
        with urlopen(carrier_url) as carrier_read, urlopen(airport_url) as airport_read:
            carrier_page = [line.decode("cp1252") for line in carrier_read]
            airport_page = [line.decode("cp1252") for line in airport_read]
        carrier_csv = csv.DictReader(carrier_page)
        airport_csv = csv.DictReader(airport_page)
        
        add_labels.carrier_pairs = {int(row["Code"]): row["Description"] for row in carrier_csv}
        add_labels.airport_pairs = {int(row["Code"]): row["Description"] for row in airport_csv}

    silver_rows = []

    for row in df.to_pylist():
        carrier_id = int(row["DOT_ID_Reporting_Airline"])
        origin_airport_id = int(row["OriginAirportID"])
        dest_airport_id = int(row["DestAirportID"])

        carrier_label = add_labels.carrier_pairs.get(carrier_id)
        origin_label = add_labels.airport_pairs.get(origin_airport_id)
        dest_label = add_labels.airport_pairs.get(dest_airport_id)

        cancelled_value = (row["Cancelled"] == 1)
        diverted_value = (row["Diverted"] == 1)
        arrival_delay = row["ArrDelay"]

        flight_date = row["FlightDate"]
        if isinstance(flight_date, str):
            flight_date = datetime.strptime(flight_date, "%Y-%m-%d").date()

        silver_row = {
            "flight_date": flight_date,
            "carrier_id": carrier_id,
            "origin_airport_id": origin_airport_id,
            "dest_airport_id": dest_airport_id,
            "flight_number": row["Flight_Number_Reporting_Airline"],
            "cancelled": cancelled_value,
            "diverted": diverted_value,
            "arr_delay_minutes": arrival_delay,
            "batch_id": row["batch_id"],
            "run_id": row["run_id"],
            "record_id": row["record_id"],
            "arrival_eligible": not cancelled_value and not diverted_value and arrival_delay < 15,
            "carrier_name": carrier_label,
            "origin_airport_name": origin_label,
            "dest_airport_name": dest_label
        }
        silver_rows.append(silver_row)

    return pa.Table.from_pylist(silver_rows, schema = table_schema)

def write_silver(context: RunContext, output_dir: Path, bronze_path: Path) -> StageResult:
    '''
    This method writes the silver file as well as the silver quarantine file. It takes in the context, output directory, and the bronze path.
    It first loads the brozne file and establish the parquet writer. The json quarantine file can be written when needed.
    Each row is checked in sets/batches and then validated as a subtable together. The validated rows and rejected rows are outputed into two different structures.
    Each batch is of size chunk_rows. If the size of the bronze file doesn't divide evenly into the max batch size, the last batch is smaller than the rest.
    The rejected rows are dealt with first, where each row is added to the quarantine file individually. Before that, the rejection reasons are discovered through the same checks.
    After the rejected rows are dealt with, the validated rows are given labels where they are also type checked, and each row is given an extra boolean value for gold analysis.
    Once the labels (if any) are added, they are then written to the silver file. The process repeats until every batch of rows are dealt with
    '''
    try:
        output_dir.mkdir(parents=True, exist_ok=True)
        silver_path = output_dir / SILVER_FILENAME
        rejected_path = output_dir / f"rejected.jsonl"

        # Silver schema goes here
        silver_schema = pa.schema([
            pa.field("flight_date", pa.date32()),
            pa.field("carrier_id", pa.int64()),
            pa.field("origin_airport_id", pa.int64()),
            pa.field("dest_airport_id", pa.int64()),
            pa.field("flight_number", pa.string()),
            pa.field("cancelled", pa.bool_()),
            pa.field("diverted", pa.bool_()),
            pa.field("arr_delay_minutes", pa.float64()),
            pa.field("batch_id", pa.string()),
            pa.field("run_id", pa.string()),
            pa.field("record_id", pa.string()),
            pa.field("arrival_eligible", pa.bool_()),
            pa.field("carrier_name", pa.string()),
            pa.field("origin_airport_name", pa.string()),
            pa.field("dest_airport_name", pa.string())],
            metadata = {
            "schema_version": str(context.schema_version),
            "source_id": context.config.source.id,
            "code_version": context.code_version
            })

        result = StageResult(stage="silver")
        result.counts = {"silver_records": 0, "rejected_silver_records": 0}
        with (
            pq.ParquetFile(bronze_path) as bronze_file,
            pq.ParquetWriter(silver_path, silver_schema, compression = "zstd") as silver_writer,
            open(rejected_path, "a", encoding="utf-8") as f
        ):
            for batch in bronze_file.iter_batches(batch_size=context.config.runtime.chunk_rows):
                df = pa.Table.from_batches([batch])
                good_table, bad_table = validate_table(df)
                if len(bad_table) != 0:
                    for row in bad_table:
                        reasons = find_reason(row)
                        entry = {
                            "batch_id": context.batch_id,
                            "run_id": context.run_id,
                            "record_id": row["record_id"],
                            "stage": "silver",
                            "row": row,
                            "reason": reasons
                        }
                        f.write(json.dumps(entry, default=str) + "\n")
                        result.counts["rejected_silver_records"] += 1
                        for reason in reasons:
                            result.reject_reasons[reason] = result.reject_reasons.get(reason, 0) + 1
                good_table = add_labels(good_table, silver_schema)
                silver_writer.write(good_table)
                result.counts["silver_records"] += good_table.num_rows
    except (OSError, pa.ArrowException) as exc:
        raise StorageError(f"Could not write Silver stage files in {output_dir}") from exc

    return result