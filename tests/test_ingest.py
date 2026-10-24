import csv
import hashlib
import json
import math
from dataclasses import replace
from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import yaml

import airline_lake.ingest as ingest_module
from airline_lake.config import load_config
from airline_lake.context import RunContext
from airline_lake.errors import ConfigError, InputError, StorageError
from airline_lake.identity import file_sha256, make_batch_id
from airline_lake.ingest import (
    build_bronze_schema,
    check_header,
    convert_row,
    convert_value,
    ingest,
    load_schema,
    write_bronze,
)
from airline_lake.storage import ObjectInfo, quarantine_key

ROOT = Path(__file__).resolve().parents[1]
FIXTURE = ROOT / "tests/fixtures/flights_tiny.csv"
SCHEMA = ROOT / "config/schemas/flights_v1.yml"


@pytest.fixture
def fields():
    return load_schema(SCHEMA)


@pytest.fixture
def context(tmp_path):
    config = load_config(ROOT / "config/project.yml")
    config = replace(
        config,
        source=replace(config.source, schema=SCHEMA),
        runtime=replace(config.runtime, temp_dir=tmp_path / "work", chunk_rows=2),
    )
    return RunContext(
        config=config,
        run_id="test-run",
        batch_id=make_batch_id(config.source.id, file_sha256(FIXTURE)),
        year=2024,
        month=1,
        code_version="test",
        schema_version=1,
    )


@pytest.fixture
def raw_row():
    return {
        "FlightDate": "2024-01-03",
        "DOT_ID_Reporting_Airline": "19790",
        "Flight_Number_Reporting_Airline": "0012",
        "OriginAirportID": "10397",
        "DestAirportID": "12892",
        "Cancelled": "0.00",
        "Diverted": "0.00",
        "ArrDelay": "-12.00",
    }


def make_csv(path, rows, header=None):
    header = list(rows[0]) if header is None else header
    with open(path, "w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=header, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)
    return path


def context_for_file(context, path):
    batch_id = make_batch_id(context.config.source.id, file_sha256(path))
    return replace(context, batch_id=batch_id)


@pytest.mark.parametrize(
    "text,kind,expected",
    [
        ("2024-01-03", "date", date(2024, 1, 3)),
        ("19790", "integer", 19790),
        ("-1", "integer", -1),
        ("0012", "string", "0012"),
        (" a ", "string", " a "),
        ("2.00", "boolean", 2.0),
        ("-12.00", "double", -12.0),
        ("", "integer", None),
        ("   ", "date", None),
        (None, "double", None),
    ],
)
def test_convert_value(text, kind, expected):
    assert convert_value(text, kind) == expected


@pytest.mark.parametrize(
    "text,kind",
    [
        ("abc", "double"),
        ("true", "boolean"),
        ("12.5", "integer"),
        ("12.0", "integer"),
        (str(2**63), "integer"),
        ("2024-02-30", "date"),
        ("20240103", "date"),
    ],
)
def test_unreadable_values_raise(text, kind):
    with pytest.raises(ValueError):
        convert_value(text, kind)


def test_nonfinite_numbers_are_left_for_silver():
    assert math.isnan(convert_value("NaN", "double"))
    assert math.isinf(convert_value("Infinity", "double"))


def test_bronze_schema_has_source_names_and_lineage(fields):
    schema = build_bronze_schema(fields)
    expected = [field["source"] for field in fields.values()]
    assert schema.names == expected + ["batch_id", "run_id", "record_id"]
    assert len(schema) == 11
    assert schema.field("Cancelled").type == pa.float64()
    assert schema.field("Diverted").type == pa.float64()
    assert schema.field("FlightDate").type == pa.date32()
    assert schema.field("DOT_ID_Reporting_Airline").nullable
    assert not schema.field("record_id").nullable


def test_conversion_does_not_apply_business_rules(raw_row, fields, context):
    raw_row.update(FlightDate="2024-02-01", Cancelled="2.00", OriginAirportID="-1")
    raw_row["DOT_ID_Reporting_Airline"] = ""
    raw_row["UnusedColumn"] = "keep only in Raw"
    converted, reasons = convert_row(raw_row, fields, context, 7)

    assert reasons == []
    assert converted["FlightDate"] == date(2024, 2, 1)
    assert converted["Cancelled"] == 2.0
    assert converted["OriginAirportID"] == -1
    assert converted["DOT_ID_Reporting_Airline"] is None
    assert converted["record_id"] == f"{context.batch_id}:7"
    assert "UnusedColumn" not in converted


def test_convert_row_collects_multiple_reasons(raw_row, fields, context):
    raw_row.update(ArrDelay="abc", OriginAirportID="bad")
    _, reasons = convert_row(raw_row, fields, context, 1)
    assert set(reasons) == {"CAST_ArrDelay", "CAST_OriginAirportID"}


def test_fixture_writes_ten_records_and_one_reject(fields, context, tmp_path):
    output = tmp_path / "output"
    result = write_bronze(context, FIXTURE, fields, output)
    parquet = pq.ParquetFile(output / "part-00001.parquet")
    table = parquet.read()

    assert result.counts == {
        "source_records": 11,
        "bronze_records": 10,
        "parse_rejected_records": 1,
    }
    assert table.num_rows == 10
    assert table.num_columns == 11
    assert parquet.metadata.num_row_groups == 5  # chunk_rows is 2 in this test.
    assert table.schema.metadata[b"schema_version"] == b"1"
    assert table["Cancelled"].to_pylist()[8] == 2.0
    assert table["DOT_ID_Reporting_Airline"].to_pylist()[9] is None
    assert table["ArrDelay"].to_pylist()[0] == -12.0
    rejects = [json.loads(line) for line in (output / "rejected.jsonl").read_text().splitlines()]
    assert len(rejects) == 1
    assert rejects[0]["record_ordinal"] == 11
    assert rejects[0]["original_values"]["ArrDelay"] == "abc"
    assert rejects[0]["reasons"] == ["CAST_ArrDelay"]


def test_record_ids_keep_gaps_and_rejects_keep_original_values(
    raw_row, fields, context, tmp_path
):
    good = dict(raw_row, Extra="unused")
    bad = dict(good, ArrDelay="abc", OriginAirportID="bad")
    path = make_csv(tmp_path / "input.csv", [good, bad, good])
    output = tmp_path / "output"
    result = write_bronze(context, path, fields, output)
    rows = pq.ParquetFile(output / "part-00001.parquet").read().to_pylist()
    reject = json.loads((output / "rejected.jsonl").read_text())

    assert [row["record_id"] for row in rows] == [
        f"{context.batch_id}:1", f"{context.batch_id}:3",
    ]
    assert result.counts["parse_rejected_records"] == 1
    assert len(reject["reasons"]) == 2
    assert reject["original_values"]["Extra"] == "unused"
    assert "Extra" not in rows[0]


def test_optional_missing_columns_become_null(raw_row, fields, context, tmp_path):
    header = [name for name in raw_row if name not in (
        "ArrDelay", "Flight_Number_Reporting_Airline"
    )]
    path = make_csv(tmp_path / "input.csv", [raw_row], header)
    output = tmp_path / "output"
    result = write_bronze(context, path, fields, output)
    row = pq.ParquetFile(output / "part-00001.parquet").read().to_pylist()[0]

    assert len(row) == 11
    assert row["ArrDelay"] is None
    assert row["Flight_Number_Reporting_Airline"] is None
    assert result.warnings


def test_missing_required_header_fails(raw_row, fields, tmp_path):
    header = [name for name in raw_row if name != "Cancelled"]
    path = make_csv(tmp_path / "input.csv", [raw_row], header)
    with pytest.raises(InputError, match="Missing required"):
        check_header(path, fields)


@pytest.mark.parametrize("text", ["", "FlightDate,Cancelled\n"])
def test_empty_or_header_only_file_fails(text, fields, tmp_path):
    path = tmp_path / "input.csv"
    path.write_text(text)
    with pytest.raises(InputError):
        check_header(path, fields)


def test_duplicate_headers_fail(raw_row, fields, tmp_path):
    header = list(raw_row) + ["ArrDelay"]
    path = tmp_path / "input.csv"
    path.write_text(",".join(header) + "\n" + ",".join(["0"] * len(header)) + "\n")
    with pytest.raises(InputError, match="duplicate"):
        check_header(path, fields)


def test_bad_column_count_is_quarantined(raw_row, fields, context, tmp_path):
    path = make_csv(tmp_path / "input.csv", [raw_row])
    with path.open("a", encoding="utf-8") as handle:
        handle.write("only,two\n")
    output = tmp_path / "output"
    result = write_bronze(context, path, fields, output)
    reject = json.loads((output / "rejected.jsonl").read_text())

    assert result.counts["source_records"] == 2
    assert result.counts["bronze_records"] == 1
    assert reject["reasons"] == ["COLUMN_COUNT"]
    assert reject["original_values"] == ["only", "two"]


def test_bom_blank_lines_and_quoted_newline(raw_row, fields, context, tmp_path):
    raw_row["Flight_Number_Reporting_Airline"] = "line one\nline two"
    path = make_csv(tmp_path / "input.csv", [raw_row])
    path.write_bytes(b"\xef\xbb\xbf" + path.read_bytes() + b"\n")
    output = tmp_path / "output"
    result = write_bronze(context, path, fields, output)
    row = pq.ParquetFile(output / "part-00001.parquet").read().to_pylist()[0]

    assert result.counts["source_records"] == 1
    assert row["Flight_Number_Reporting_Airline"] == "line one\nline two"


def test_malformed_csv_fails_instead_of_returning_counts(raw_row, fields, context, tmp_path):
    path = make_csv(tmp_path / "input.csv", [raw_row])
    with path.open("a", encoding="utf-8") as handle:
        handle.write('"unfinished')
    with pytest.raises(InputError, match="parsed completely"):
        write_bronze(context, path, fields, tmp_path / "output")


def test_output_directory_is_not_overwritten(fields, context, tmp_path):
    output = tmp_path / "output"
    write_bronze(context, FIXTURE, fields, output)
    original = (output / "part-00001.parquet").read_bytes()
    with pytest.raises(StorageError):
        write_bronze(context, FIXTURE, fields, output)
    assert (output / "part-00001.parquet").read_bytes() == original


@pytest.mark.parametrize("change", ["bad_type", "duplicate_source", "csv_format"])
def test_bad_schema_configuration_fails(change, tmp_path):
    schema = yaml.safe_load(SCHEMA.read_text())
    if change == "bad_type":
        schema["fields"]["flight_date"]["type"] = "unknown"
    elif change == "duplicate_source":
        schema["fields"]["carrier_id"]["source"] = "FlightDate"
    else:
        schema["csv"]["delimiter"] = ";"
    path = tmp_path / "schema.yml"
    path.write_text(yaml.safe_dump(schema))
    with pytest.raises(ConfigError):
        load_schema(path)


class FakeStore:
    """Keep tiny test objects in memory instead of connecting to Garage."""

    def __init__(self):
        self.objects = {}

    def put_file(self, local_path, key):
        if key in self.objects:
            raise StorageError("Object already exists")
        data = Path(local_path).read_bytes()
        self.objects[key] = data
        return ObjectInfo(key, len(data), hashlib.sha256(data).hexdigest())

    def stat(self, key):
        if key not in self.objects:
            return None
        return ObjectInfo(key, len(self.objects[key]))

    def sha256(self, key):
        return hashlib.sha256(self.objects[key]).hexdigest()


@pytest.fixture
def fake_store(monkeypatch):
    store = FakeStore()
    monkeypatch.setattr(ingest_module, "ObjectStore", lambda config: store)
    return store


def test_ingest_returns_raw_bronze_and_quarantine(context, fake_store):
    result = ingest(context, FIXTURE)
    assert {file.layer for file in result.files} == {"raw", "bronze", "quarantine"}
    assert result.counts["bronze_records"] == 10
    assert len(fake_store.objects) == 3
    raw_file = next(file for file in result.files if file.layer == "raw")
    assert fake_store.objects[raw_file.key] == FIXTURE.read_bytes()
    for file in result.files:
        data = fake_store.objects[file.key]
        assert file.size_bytes == len(data)
        assert file.sha256 == hashlib.sha256(data).hexdigest()
    reject_file = next(file for file in result.files if file.layer == "quarantine")
    assert "/stage=bronze/" in reject_file.key


def test_retry_uses_new_run_prefix_and_reuses_raw(context, fake_store):
    first = ingest(context, FIXTURE)
    second = ingest(replace(context, run_id="retry-run"), FIXTURE)
    first_raw = next(file.key for file in first.files if file.layer == "raw")
    second_raw = next(file.key for file in second.files if file.layer == "raw")
    assert first_raw == second_raw
    assert len(fake_store.objects) == 5
    assert any("reused" in warning for warning in second.warnings)


def test_wrong_batch_id_fails_before_upload(context, fake_store):
    with pytest.raises(InputError, match="does not match"):
        ingest(replace(context, batch_id="wrong"), FIXTURE)
    assert fake_store.objects == {}


def test_all_rejected_input_keeps_evidence_but_does_not_upload_bronze(
    raw_row, context, fake_store, tmp_path
):
    path = make_csv(tmp_path / "input.csv", [dict(raw_row, ArrDelay="abc")])
    current = context_for_file(context, path)
    with pytest.raises(InputError, match="All records"):
        ingest(current, path)
    assert any(key.startswith("raw/") for key in fake_store.objects)
    assert quarantine_key(current.run_id, "bronze") in fake_store.objects
    assert not any(key.startswith("bronze/") for key in fake_store.objects)


def test_source_change_does_not_upload_derived_outputs(
    context, fake_store, monkeypatch, tmp_path
):
    path = tmp_path / "input.csv"
    path.write_bytes(FIXTURE.read_bytes())
    original_writer = ingest_module.write_bronze

    def write_then_change(*args):
        result = original_writer(*args)
        with path.open("a") as handle:
            handle.write("\n")
        return result

    monkeypatch.setattr(ingest_module, "write_bronze", write_then_change)
    with pytest.raises(InputError, match="changed during"):
        ingest(context, path)
    assert len(fake_store.objects) == 1
    assert all(key.startswith("raw/") for key in fake_store.objects)


def test_upload_failure_is_not_reported_as_success(context, fake_store, monkeypatch):
    original_put = fake_store.put_file

    def fail_bronze(local_path, key):
        if key.startswith("bronze/"):
            raise StorageError("Simulated upload failure")
        return original_put(local_path, key)

    monkeypatch.setattr(fake_store, "put_file", fail_bronze)
    with pytest.raises(StorageError, match="Simulated"):
        ingest(context, FIXTURE)
    assert not any(key.startswith("bronze/") for key in fake_store.objects)


def test_quarantine_key_preserves_old_calls_and_separates_stages():
    assert quarantine_key("run-1") == "quarantine/run=run-1/rejected.jsonl"
    assert quarantine_key("run-1", "bronze") != quarantine_key("run-1", "silver")