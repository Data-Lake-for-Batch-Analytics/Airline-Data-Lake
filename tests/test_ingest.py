"""Bronze unit tests: real CSV/Parquet files, with Garage replaced in memory.

pytest supplies a fresh tmp_path for each test. Fixtures prepare shared test
inputs, and monkeypatch temporarily replaces a dependency for one test only.
The real Garage checks live in test_garage_integration.py and are opt-in.
"""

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
from airline_lake.errors import (
    ConfigError,
    InputError,
    ReconciliationError,
    StorageError,
)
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
from airline_lake.storage import ObjectInfo, quarantine_key, raw_key

ROOT = Path(__file__).resolve().parents[1]
FIXTURE = ROOT / "tests/fixtures/flights_tiny.csv"
SCHEMA = ROOT / "config/schemas/flights_v1.yml"


@pytest.fixture
def fields():
    """Use the same schema file as the application."""
    return load_schema(SCHEMA)


@pytest.fixture
def context(tmp_path):
    """Use a temporary work folder and small chunks to exercise buffer flushing."""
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
    """Provide a fresh valid CSV row that each test can change independently."""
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
    """Write a tiny input file; an explicit header can leave out selected columns."""
    header = list(rows[0]) if header is None else header
    with open(path, "w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=header, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)
    return path


def context_for_file(context, path):
    """Match the batch ID to a newly created input instead of the shared fixture."""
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
    """Each parametrized case checks one supported type or blank-value rule."""
    assert convert_value(text, kind) == expected


@pytest.mark.parametrize(
    "text,kind",
    [
        ("abc", "double"),
        ("true", "boolean"),
        ("12.5", "integer"),
        ("12.0", "integer"),
        ("2024-02-30", "date"),
    ],
)
def test_unreadable_values_raise(text, kind):
    """Bad numeric text and impossible dates must fail conversion."""
    with pytest.raises(ValueError):
        convert_value(text, kind)


def test_nonfinite_numbers_are_left_for_silver():
    """NaN and infinity are readable floats; transform decides whether to allow them."""
    assert math.isnan(convert_value("NaN", "double"))
    assert math.isinf(convert_value("Infinity", "double"))


def test_bronze_schema_has_source_names_and_lineage(fields):
    """Check all eight source columns, numeric flags, and three required lineage IDs."""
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
    """Keep parseable values even when later validation should reject them."""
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
    """A row with two bad fields should explain both failures."""
    raw_row.update(ArrDelay="abc", OriginAirportID="bad")
    _, reasons = convert_row(raw_row, fields, context, 1)
    assert set(reasons) == {"CAST_ArrDelay", "CAST_OriginAirportID"}


def test_fixture_writes_ten_records_and_one_reject(fields, context, tmp_path):
    """Read the output files back and reconcile their contents with the returned counts."""
    output = tmp_path / "output"
    result = write_bronze(context, FIXTURE, fields, output)
    parquet = pq.ParquetFile(output / "part-00001.parquet")
    table = parquet.read()

    assert result.counts == {
        "source_records": 11,
        "bronze_records": 10,
        "parse_rejected_records": 1,
    }
    assert result.stage == "bronze"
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


def test_record_ids_keep_gaps_and_rejects_keep_original_values(raw_row, fields, context, tmp_path):
    """Reject the middle row without renumbering accepted rows or losing extra values."""
    good = dict(raw_row, Extra="unused")
    # The middle row has two errors, but still counts as one rejected record.
    bad = dict(good, ArrDelay="abc", OriginAirportID="bad")
    path = make_csv(tmp_path / "input.csv", [good, bad, good])
    output = tmp_path / "output"
    result = write_bronze(context, path, fields, output)
    rows = pq.ParquetFile(output / "part-00001.parquet").read().to_pylist()
    reject = json.loads((output / "rejected.jsonl").read_text())

    # Accepted rows keep positions 1 and 3 from the original input.
    assert [row["record_id"] for row in rows] == [
        f"{context.batch_id}:1",
        f"{context.batch_id}:3",
    ]
    assert result.counts["parse_rejected_records"] == 1
    assert len(reject["reasons"]) == 2
    assert reject["original_values"]["Extra"] == "unused"
    assert "Extra" not in rows[0]


def test_optional_missing_columns_become_null(raw_row, fields, context, tmp_path):
    """An absent optional header still produces its nullable Parquet column."""
    header = [
        name for name in raw_row if name not in ("ArrDelay", "Flight_Number_Reporting_Airline")
    ]
    path = make_csv(tmp_path / "input.csv", [raw_row], header)
    output = tmp_path / "output"
    result = write_bronze(context, path, fields, output)
    row = pq.ParquetFile(output / "part-00001.parquet").read().to_pylist()[0]

    assert len(row) == 11
    assert row["ArrDelay"] is None
    assert row["Flight_Number_Reporting_Airline"] is None
    assert result.warnings


def test_missing_required_header_fails(raw_row, fields, tmp_path):
    """A missing required column stops the file before row conversion."""
    header = [name for name in raw_row if name != "Cancelled"]
    path = make_csv(tmp_path / "input.csv", [raw_row], header)
    with pytest.raises(InputError, match="Missing required"):
        check_header(path, fields)


@pytest.mark.parametrize("text", ["", "FlightDate,Cancelled\n"])
def test_empty_or_header_only_file_fails(text, fields, tmp_path):
    """Require at least a header and one data record."""
    path = tmp_path / "input.csv"
    path.write_text(text)
    with pytest.raises(InputError):
        check_header(path, fields)


def test_duplicate_headers_fail(raw_row, fields, tmp_path):
    """Duplicate names would make value-to-column mapping ambiguous."""
    header = list(raw_row) + ["ArrDelay"]
    path = tmp_path / "input.csv"
    path.write_text(",".join(header) + "\n" + ",".join(["0"] * len(header)) + "\n")
    with pytest.raises(InputError, match="duplicate"):
        check_header(path, fields)


def test_bad_column_count_is_quarantined(raw_row, fields, context, tmp_path):
    """Keep every value in a malformed-width row instead of dropping extras with zip."""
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
    """An encoding marker and blank lines must not create extra records."""
    raw_row["Flight_Number_Reporting_Airline"] = "line one\nline two"
    path = make_csv(tmp_path / "input.csv", [raw_row])
    path.write_bytes(b"\xef\xbb\xbf" + path.read_bytes() + b"\n")
    output = tmp_path / "output"
    result = write_bronze(context, path, fields, output)
    row = pq.ParquetFile(output / "part-00001.parquet").read().to_pylist()[0]

    assert result.counts["source_records"] == 1
    assert row["Flight_Number_Reporting_Airline"] == "line one\nline two"


def test_malformed_csv_fails_instead_of_returning_counts(raw_row, fields, context, tmp_path):
    """An unfinished quote prevents a trustworthy complete-file result."""
    path = make_csv(tmp_path / "input.csv", [raw_row])
    with path.open("a", encoding="utf-8") as handle:
        handle.write('"unfinished')
    with pytest.raises(InputError, match="parsed completely"):
        write_bronze(context, path, fields, tmp_path / "output")


def test_output_directory_is_not_overwritten(fields, context, tmp_path):
    """A retry needs a new directory and must leave the previous output untouched."""
    output = tmp_path / "output"
    write_bronze(context, FIXTURE, fields, output)
    original = (output / "part-00001.parquet").read_bytes()
    with pytest.raises(StorageError):
        write_bronze(context, FIXTURE, fields, output)
    assert (output / "part-00001.parquet").read_bytes() == original


@pytest.mark.parametrize("change", ["bad_type", "duplicate_source", "csv_format"])
def test_bad_schema_configuration_fails(change, tmp_path):
    """Reject unsupported types, duplicate source names, and unsupported CSV formats."""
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
    """Keep tiny objects in memory so tests can control storage behavior.

    This lets us simulate failures without changing a real Garage service.
    It does not prove Garage works; the integration tests cover that separately.
    """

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
    """Replace only the storage dependency; pytest restores it after each test."""
    store = FakeStore()
    monkeypatch.setattr(ingest_module, "ObjectStore", lambda config: store)
    return store


def test_ingest_returns_raw_bronze_and_quarantine(context, fake_store):
    """Run ingestion with fake storage and verify every uploaded descriptor against its bytes."""
    result = ingest(context, FIXTURE)
    assert result.stage == "bronze"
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
    """Two runs of identical input share Raw but have separate derived outputs."""
    first = ingest(context, FIXTURE)
    second = ingest(replace(context, run_id="retry-run"), FIXTURE)
    first_raw = next(file.key for file in first.files if file.layer == "raw")
    second_raw = next(file.key for file in second.files if file.layer == "raw")
    assert first_raw == second_raw
    assert len(fake_store.objects) == 5
    assert any("reused" in warning for warning in second.warnings)


def test_wrong_batch_id_fails_before_upload(context, fake_store):
    """The context must identify this exact input; a mismatch must not upload anything."""
    with pytest.raises(InputError, match="does not match"):
        ingest(replace(context, batch_id="wrong"), FIXTURE)
    assert fake_store.objects == {}


def test_all_rejected_input_keeps_evidence_but_does_not_upload_bronze(
    raw_row, context, fake_store, tmp_path
):
    """Keep the original and rejection reasons when no row can be converted."""
    path = make_csv(tmp_path / "input.csv", [dict(raw_row, ArrDelay="abc")])
    current = context_for_file(context, path)
    with pytest.raises(InputError, match="All records"):
        ingest(current, path)
    assert any(key.startswith("raw/") for key in fake_store.objects)
    assert quarantine_key(current.run_id, "bronze") in fake_store.objects
    assert not any(key.startswith("bronze/") for key in fake_store.objects)


def test_source_change_does_not_upload_derived_outputs(context, fake_store, monkeypatch, tmp_path):
    """Simulate another process editing the input before derived uploads begin."""
    path = tmp_path / "input.csv"
    path.write_bytes(FIXTURE.read_bytes())
    original_writer = ingest_module.write_bronze

    # Change the input after local conversion, before ingest checks its hash.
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
    """Force a Bronze upload failure and check that ingestion raises instead of succeeding."""
    original_put = fake_store.put_file

    # Let Raw and quarantine succeed, then fail the last upload.
    def fail_bronze(local_path, key):
        if key.startswith("bronze/"):
            raise StorageError("Simulated upload failure")
        return original_put(local_path, key)

    monkeypatch.setattr(fake_store, "put_file", fail_bronze)
    with pytest.raises(StorageError, match="Simulated"):
        ingest(context, FIXTURE)
    assert not any(key.startswith("bronze/") for key in fake_store.objects)


def test_quarantine_key_separates_stages():
    """The stage name must be visible in the rejection path."""
    assert quarantine_key("run-1", "bronze") == "quarantine/run=run-1/stage=bronze/rejected.jsonl"
    assert quarantine_key("run-1", "bronze") != quarantine_key("run-1", "silver")


@pytest.mark.parametrize("value", [None, "", "123"])
def test_convert_value_rejects_unknown_type(value):
    """A bad schema type is a configuration error, even when the cell is blank."""
    with pytest.raises(ConfigError, match="Unsupported schema type: unknown"):
        convert_value(value, "unknown")


def test_build_bronze_schema_rejects_unknown_type(fields):
    """Check the schema builder directly, as well as through load_schema."""
    fields["flight_date"]["type"] = "unknown"
    with pytest.raises(ConfigError, match="Unsupported schema type: unknown"):
        build_bronze_schema(fields)


@pytest.mark.parametrize("source", ["batch_id", "run_id", "record_id", "FlightDate"])
def test_build_bronze_schema_rejects_reserved_or_duplicate_names(fields, source):
    """Data columns cannot overwrite lineage IDs or another source column."""
    fields["carrier_id"]["source"] = source
    with pytest.raises(ConfigError, match="Repeated or reserved source column"):
        build_bronze_schema(fields)


@pytest.mark.parametrize("value", [-(2**63), 2**63 - 1])
def test_int64_boundary_values_are_accepted(value):
    """The smallest and largest signed 64-bit integers both fit in Bronze."""
    assert convert_value(str(value), "integer") == value


@pytest.mark.parametrize("value", [-(2**63) - 1, 2**63])
def test_integers_outside_int64_raise(value):
    """Reject values just outside either boundary before Arrow tries to store them."""
    with pytest.raises(ValueError, match="doesn't fit in int64"):
        convert_value(str(value), "integer")


@pytest.mark.parametrize("value", ["20240103", "2024-W01-3"])
def test_parseable_dates_must_use_year_month_day(value):
    """Python accepts compact and ISO week dates, but our CSV format does not."""
    # Show this is the format guard, not Python rejecting an unreadable date.
    assert date.fromisoformat(value) == date(2024, 1, 3)
    with pytest.raises(ValueError, match="Date must use YYYY-MM-DD"):
        convert_value(value, "date")


def test_date_allows_surrounding_whitespace():
    """Trimming whitespace does not change the required date format."""
    assert convert_value(" 2024-01-03 ", "date") == date(2024, 1, 3)


@pytest.mark.parametrize("value", [-(2**63) - 1, 2**63])
def test_integer_overflow_quarantines_the_row(value, raw_row, fields, context, tmp_path):
    """An oversized ID must reject its row without stopping conversion of other rows."""
    bad = dict(raw_row, OriginAirportID=str(value))
    path = make_csv(tmp_path / "input.csv", [raw_row, bad])
    output = tmp_path / "output"
    result = write_bronze(context, path, fields, output)
    reject = json.loads((output / "rejected.jsonl").read_text())
    assert result.counts == {
        "source_records": 2,
        "bronze_records": 1,
        "parse_rejected_records": 1,
    }
    assert reject["reasons"] == ["CAST_OriginAirportID"]
    assert reject["original_values"]["OriginAirportID"] == str(value)


@pytest.mark.parametrize("chunk_rows", [0, -1, True, 1.5, "2"])
def test_invalid_chunk_size_fails_before_writing(chunk_rows, fields, context, tmp_path):
    """Reject invalid runtime settings before creating an output directory."""
    config = replace(context.config, runtime=replace(context.config.runtime, chunk_rows=chunk_rows))
    output = tmp_path / "output"
    with pytest.raises(ConfigError, match="positive integer"):
        write_bronze(replace(context, config=config), FIXTURE, fields, output)
    assert not output.exists()


@pytest.mark.parametrize(
    "schema,reason",
    [
        ([], "not a YAML mapping"),
        ({"csv": []}, "csv section is not a mapping"),
        ({}, "non-empty `fields` mapping"),
        ({"fields": {}}, "non-empty `fields` mapping"),
        ({"fields": {"x": "text"}}, "field must be a mapping"),
        ({"fields": {"x": {"type": "string"}}}, "needs a source name"),
        ({"fields": {"x": {"source": " "}}}, "needs a source name"),
        ({"fields": {"x": {"source": "X"}}}, "needs a type"),
        (
            {"fields": {"x": {"source": "X", "type": "string", "required": "yes"}}},
            "required must be true or false",
        ),
    ],
)
def test_incomplete_schema_fails_clearly(schema, reason, tmp_path):
    """Each malformed YAML shape should produce a useful configuration error."""
    path = tmp_path / "schema.yml"
    path.write_text(yaml.safe_dump(schema), encoding="utf-8")
    with pytest.raises(ConfigError, match=reason):
        load_schema(path)


@pytest.mark.parametrize("contents", [None, b"fields: [", b"\xff"])
def test_unreadable_schema_fails(contents, tmp_path):
    """Missing files, invalid YAML, and invalid UTF-8 all need readable errors."""
    path = tmp_path / "schema.yml"
    if contents is not None:
        path.write_bytes(contents)
    with pytest.raises(ConfigError, match="Can't read schema"):
        load_schema(path)


@pytest.mark.parametrize(
    "setting,value",
    [("encoding", "latin-1"), ("delimiter", ";"), ("header", False), ("empty_is_null", False)],
)
def test_unsupported_csv_settings_fail(setting, value, tmp_path):
    """Do not silently read a CSV using different settings from its schema."""
    schema = yaml.safe_load(SCHEMA.read_text())
    schema.setdefault("csv", {})[setting] = value
    path = tmp_path / "schema.yml"
    path.write_text(yaml.safe_dump(schema), encoding="utf-8")
    with pytest.raises(ConfigError, match=f"requires {setting}="):
        load_schema(path)


@pytest.mark.parametrize("contents", [None, b"\xff", b'"unfinished'])
def test_unreadable_csv_header_fails(contents, fields, tmp_path):
    """Fail early for missing, undecodable, or malformed input."""
    path = tmp_path / "input.csv"
    if contents is not None:
        path.write_bytes(contents)
    with pytest.raises(InputError, match="Cannot read"):
        check_header(path, fields)


def test_blank_first_line_is_not_a_header(fields, tmp_path):
    """A blank first line gives an empty list rather than None."""
    path = tmp_path / "input.csv"
    path.write_text("\nFlightDate,Cancelled\n2024-01-03,0\n", encoding="utf-8")
    with pytest.raises(InputError, match="no header"):
        check_header(path, fields)


def test_blank_cells_are_records_but_blank_lines_are_not(raw_row, fields, context, tmp_path):
    """Skip empty physical lines, but keep a correctly sized row of empty cells."""
    path = make_csv(tmp_path / "input.csv", [dict.fromkeys(raw_row, "")])
    header, data = path.read_text().splitlines()
    path.write_text(header + "\n\n" + data + "\n\n", encoding="utf-8")
    output = tmp_path / "output"
    result = write_bronze(context, path, fields, output)
    row = pq.ParquetFile(output / "part-00001.parquet").read().to_pylist()[0]
    assert result.counts["source_records"] == 1
    assert result.counts["bronze_records"] == 1
    assert all(row[name] is None for name in raw_row)


@pytest.mark.parametrize("change", ["header", "rows_removed", "empty_file"])
def test_input_changes_between_header_check_and_read(
    change, raw_row, fields, context, tmp_path, monkeypatch
):
    """Reproduce a file edit in the gap between validation and the processing read."""
    path = make_csv(tmp_path / "input.csv", [raw_row])
    original_check = check_header

    def check_then_change(csv_path, schema_fields):
        header = original_check(csv_path, schema_fields)
        if change == "header":
            path.write_text("Changed\nvalue\n", encoding="utf-8")
        elif change == "rows_removed":
            path.write_text(",".join(header) + "\n", encoding="utf-8")
        else:
            path.write_text("", encoding="utf-8")
        return header

    monkeypatch.setattr(ingest_module, "check_header", check_then_change)
    reason = {
        "header": "header changed",
        "rows_removed": "no data records",
        "empty_file": "parsed completely",
    }[change]
    with pytest.raises(InputError, match=reason):
        write_bronze(context, path, fields, tmp_path / "output")


def test_arrow_write_error_stops_the_stage(fields, context, tmp_path, monkeypatch):
    """A Parquet writer failure must not look like a successful conversion."""

    def fail_writer(*args, **kwargs):
        raise pa.ArrowInvalid("Simulated writer failure")

    monkeypatch.setattr(ingest_module.pq, "ParquetWriter", fail_writer)
    with pytest.raises(StorageError, match="Could not write Bronze"):
        write_bronze(context, FIXTURE, fields, tmp_path / "output")


def test_parquet_count_mismatch_stops_the_stage(fields, context, tmp_path, monkeypatch):
    """Simulate a writer losing rows and make sure the on-disk count catches it."""
    original_writer = pq.ParquetWriter

    class DroppingWriter:
        def __init__(self, *args, **kwargs):
            self.writer = original_writer(*args, **kwargs)

        def __enter__(self):
            return self

        def __exit__(self, *args):
            self.writer.close()

        def write_table(self, table):
            # Deliberately lose one row from each group to mimic a writing bug.
            self.writer.write_table(table.slice(1))

    monkeypatch.setattr(ingest_module.pq, "ParquetWriter", DroppingWriter)
    with pytest.raises(ReconciliationError, match="Parquet row count"):
        write_bronze(context, FIXTURE, fields, tmp_path / "output")


def test_missing_input_does_not_upload(context, fake_store, tmp_path):
    """A nonexistent input must fail before Garage receives anything."""
    with pytest.raises(InputError, match="Input file not found"):
        ingest(context, tmp_path / "missing.csv")
    assert fake_store.objects == {}


def test_existing_raw_with_different_bytes_is_not_replaced(context, fake_store):
    """Protect stored evidence if a Raw path contains unexpected bytes."""
    key = raw_key(context.year, context.month, context.batch_id)
    fake_store.objects[key] = b"unexpected existing data"
    with pytest.raises(StorageError, match="contents differ"):
        ingest(context, FIXTURE)
    assert fake_store.objects == {key: b"unexpected existing data"}


def test_quarantine_upload_failure_stops_before_bronze(context, fake_store, monkeypatch):
    """Do not upload accepted rows when saving the rejection evidence fails."""
    original_put = fake_store.put_file

    def fail_quarantine(local_path, key):
        if key.startswith("quarantine/"):
            raise StorageError("Simulated quarantine failure")
        return original_put(local_path, key)

    monkeypatch.setattr(fake_store, "put_file", fail_quarantine)
    with pytest.raises(StorageError, match="quarantine failure"):
        ingest(context, FIXTURE)
    assert len(fake_store.objects) == 1
    assert all(key.startswith("raw/") for key in fake_store.objects)
