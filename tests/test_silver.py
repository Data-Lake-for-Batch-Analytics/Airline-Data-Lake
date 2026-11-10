import pytest

from pathlib import Path

from airline_lake.silver import(
    read_bronze,
    validate_table,
    find_reason,
    add_labels,
    write_silver
)

ROOT = Path(__file__).resolve().parents[1]
FIXTURE = ROOT / "tests/fixtures/flights_tiny.csv"

# def test_reading():
#     assert

# def test_validation():
#     assert


sample_rejected_row = {
    "DOT_ID_Reporting_Airline": -19051, 
    "OriginAirportID": 10023, 
    "DestAirportID": 10026, 
    "FlightDate": "",
    "Cancelled": 2,
    "Diverted": 0,
    "batch_id": 25,
    "run_id": "",
    "record_id": ""
    }
def test_finding_reason():
    reasons = find_reason(sample_rejected_row)
    assert len(reasons) == 5
    assert reasons[:3] == ["Missing required field: FlightDate", "Missing required field: run_id", "Missing required field: record_id"]
    assert reasons[3] == "Invalid ID in field DOT_ID_Reporting_Airline; expected a positive integer"
    assert reasons[4] == "Invalid boolean value in field Cancelled; expected 0 or 1"

# def test_added_labels():
#     assert

# def test_silver():
#     assert