import pytest
import pyarrow as pa
import pyarrow.parquet as pq

from pathlib import Path

from airline_lake.ingest import write_bronze, load_schema
from airline_lake.config import load_config
from airline_lake.context import RunContext
from airline_lake.identity import file_sha256, make_batch_id
from dataclasses import replace

from airline_lake.silver import(
    read_bronze,
    validate_table,
    find_reason,
    add_labels,
    write_silver
)

ROOT = Path(__file__).resolve().parents[1]
FIXTURE = ROOT / "tests/fixtures/flights_tiny.csv"
SCHEMA = ROOT / "config/schemas/flights_v1.yml"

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
    pa.field("dest_airport_name", pa.string())])

# Taken from test_ingest.py
def context(tmp_path: Path, filePath: Path):
    config = load_config(ROOT / "config/project.yml")
    config = replace(
        config,
        source=replace(config.source, schema=SCHEMA),
        runtime=replace(config.runtime, temp_dir=tmp_path / "work", chunk_rows=2),
    )
    return RunContext(
        config=config,
        run_id="test-run",
        batch_id=make_batch_id(config.source.id, file_sha256(filePath)),
        year=2024,
        month=1,
        code_version="test",
        schema_version=1,
    )

@pytest.fixture(scope="session")
def bronze_file(tmp_path_factory):
    shareTMP = tmp_path_factory.mktemp("bronze-file")
    output = shareTMP / "output"

    testContext = context(shareTMP, FIXTURE)
    result = write_bronze(testContext, FIXTURE, load_schema(SCHEMA), output)
    print(result.counts["bronze_records"])

    return output / "part-00001.parquet"


@pytest.fixture
def construct_table():
    FlightDate = pa.array(["2024-01-03", "2024-01-03", "2024-01-04", "2024-01-05", "2024-01-09"])
    DOT_ID_Reporting_Airline = pa.array([19790, 19790, 19790, 19030, 19030])
    Flight_Number_Reporting_Airline = pa.array(["1234", "1235", "1236", "88", "502"])
    OriginAirportID = pa.array([10397, 10397, 10397, 11298, 13930])
    DestAirportID = pa.array([12892, 12892, 12892, 13930, 10397])
    Cancelled = pa.array([0.00, 0.00, 0.00, 0.00, 0.00])
    Diverted = pa.array([0.00, 0.00, 0.00, 0.00, 0.00])
    ArrDelay = pa.array([-12.00, 14.00, 15.00, 95.00, None])
    batch_id = pa.array(["b1", "b2", "b3", "b4", "b5"])
    run_id = pa.array(["r1", "r2", "r3", "r4", "r5"])
    record_id = pa.array(["x1", "x2", "x3", "x4", "x5"])
    names = ["FlightDate", "DOT_ID_Reporting_Airline", "Flight_Number_Reporting_Airline", "OriginAirportID", "DestAirportID", "Cancelled", "Diverted", "ArrDelay", "batch_id", "run_id", "record_id"]

    return pa.Table.from_arrays([FlightDate,DOT_ID_Reporting_Airline,Flight_Number_Reporting_Airline,OriginAirportID,DestAirportID,Cancelled,Diverted,ArrDelay,batch_id,run_id,record_id], names = names)

def test_reading_and_writing(tmp_path, bronze_file):
    output = tmp_path / "output-silver"
    testContext = context(tmp_path, bronze_file)

    result = read_bronze(testContext, bronze_file)
    assert result.stage == "silver"
    assert result.counts["silver_records"] == 5
    assert result.counts["rejected_silver_records"] == 5

def test_validation(construct_table):
    good, bad = validate_table(construct_table)
    assert len(bad) == 1
    assert bad[0]["DestAirportID"] == 10397
    assert good.num_rows == 4
    assert good.column("OriginAirportID").to_pylist() == [10397, 10397, 10397, 11298]


sample_rejected_row = {
    "DOT_ID_Reporting_Airline": -19051, 
    "OriginAirportID": 10023, 
    "DestAirportID": 10026, 
    "FlightDate": "2024-01-02",
    "Cancelled": 2,
    "Diverted": 0,
    "batch_id": 25,
    "run_id": "",
    "record_id": ""
    }

def test_find_reason():
    reasons = find_reason(sample_rejected_row)
    assert len(reasons) == 4
    assert reasons[:2] == ["Missing required field: run_id", "Missing required field: record_id"]
    assert reasons[2] == "Invalid ID in field DOT_ID_Reporting_Airline; expected a positive integer"
    assert reasons[3] == "Invalid boolean value in field Cancelled; expected 0 or 1"

def test_added_labels(construct_table):
    good, bad = validate_table(construct_table)
    goodLabels = add_labels(good, silver_schema)
    assert goodLabels.column("carrier_name").to_pylist() == ["Delta Air Lines Inc.: DL", "Delta Air Lines Inc.: DL", "Delta Air Lines Inc.: DL", None]
    assert goodLabels.column("origin_airport_name").to_pylist() == ["Atlanta, GA: Hartsfield-Jackson Atlanta International", "Atlanta, GA: Hartsfield-Jackson Atlanta International", "Atlanta, GA: Hartsfield-Jackson Atlanta International", "Dallas/Fort Worth, TX: Dallas/Fort Worth International"]

def test_writing(tmp_path, bronze_file):
    results = write_silver(context(tmp_path, bronze_file), tmp_path / "output-silver", bronze_file)
    
    assert results.counts["silver_records"] == 7
    assert results.counts["rejected_silver_records"] == 3
    assert pq.read_metadata(tmp_path / "output-silver" / "part-00002.parquet").num_rows == 7
    assert pq.read_metadata(tmp_path / "output-silver" / "part-00002.parquet").num_columns == 15