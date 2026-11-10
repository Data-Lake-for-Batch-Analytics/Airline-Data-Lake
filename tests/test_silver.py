import pytest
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
    write_bronze(testContext, FIXTURE, load_schema(SCHEMA), output)

    return output / "part-00001.parquet"

def test_reading(tmp_path, bronze_file):
    output = tmp_path / "output-silver"
    testContext = context(tmp_path, bronze_file)

    result = read_bronze(testContext, bronze_file)
    assert result.stage == "silver"
    assert result.counts["silver_records"] == 5
    assert result.counts["rejected_silver_records"] == 5

# def test_validation():
#     assert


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

# def test_added_labels():
#     assert

# def test_silver():
#     assert