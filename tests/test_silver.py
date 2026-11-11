"""Small Silver tests using real Bronze output and local test reference files.

Only Garage is replaced in memory. No downloads, credentials, or running
containers are needed. pytest gives every test its own temporary directory.
"""

import hashlib
import json
import math
import shutil
from dataclasses import replace
from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import airline_lake.silver as silver_module
from airline_lake.config import load_config
from airline_lake.context import OutputFile, RunContext
from airline_lake.errors import InputError, ReconciliationError, ReferenceError_, StorageError
from airline_lake.identity import file_sha256, make_batch_id
from airline_lake.ingest import BRONZE_FILENAME, load_schema, write_bronze
from airline_lake.silver import (
    SILVER_FILENAME,
    SILVER_SCHEMA,
    read_bronze,
    reference_key,
    write_silver,
)
from airline_lake.storage import ObjectInfo

ROOT = Path(__file__).resolve().parents[1]
FIXTURE = ROOT / "tests/fixtures/flights_tiny.csv"


@pytest.fixture
def prepared(tmp_path):
    """Build Bronze with the original CSV-based batch ID, just like the pipeline."""
    refs = tmp_path / "reference"
    shutil.copytree(ROOT / "tests/fixtures/references", refs)
    config = load_config(ROOT / "config/project.yml")
    config = replace(
        config,
        source=replace(
            config.source, schema=ROOT / "config/schemas/flights_v1.yml", reference_dir=refs
        ),
        runtime=replace(config.runtime, temp_dir=tmp_path / "work", chunk_rows=2),
    )
    context = RunContext(
        config,
        "silver-test",
        make_batch_id(config.source.id, file_sha256(FIXTURE)),
        2024,
        1,
        "test",
        1,
    )
    output = tmp_path / "bronze"
    result = write_bronze(context, FIXTURE, load_schema(config.source.schema), output)
    path = output / BRONZE_FILENAME
    descriptor = OutputFile(
        "bronze",
        "flights",
        "bronze/test.parquet",
        file_sha256(path),
        path.stat().st_size,
        result.counts["bronze_records"],
    )
    return context, path, descriptor


class FakeStore:
    """Store bytes locally so upload failures can be tested without real Garage."""

    def __init__(self):
        self.objects = {}

    def put_file(self, path, key):
        if key in self.objects:
            raise StorageError("Object already exists")
        data = Path(path).read_bytes()
        self.objects[key] = data
        return ObjectInfo(key, len(data), hashlib.sha256(data).hexdigest())

    def stat(self, key):
        data = self.objects.get(key)
        return None if data is None else ObjectInfo(key, len(data))

    def sha256(self, key):
        return hashlib.sha256(self.objects[key]).hexdigest()


@pytest.fixture
def store(monkeypatch):
    fake = FakeStore()
    monkeypatch.setattr(silver_module, "ObjectStore", lambda config: fake)
    return fake


def rewrite_bronze(path, descriptor, rows, schema=None):
    """Create a deliberate test input while keeping its descriptor accurate."""
    if schema is None:
        schema = pq.read_schema(path)
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), path)
    return replace(
        descriptor, sha256=file_sha256(path), size_bytes=path.stat().st_size, row_count=len(rows)
    )


def test_fixture_connects_bronze_silver_and_gold_inputs(prepared, store):
    """Check the whole Silver stage and independently calculate the future Gold metrics."""
    context, path, descriptor = prepared
    result = read_bronze(context, path, descriptor)
    output = context.config.runtime.temp_dir / context.run_id / "silver"
    table = pq.ParquetFile(output / SILVER_FILENAME).read()
    rows = table.to_pylist()

    assert result.stage == "silver"
    assert (
        result.counts["bronze_records"],
        result.counts["silver_records"],
        result.counts["rejected_silver_records"],
    ) == (10, 8, 2)
    assert table.schema.remove_metadata() == SILVER_SCHEMA
    assert all(
        row["batch_id"] == context.batch_id and row["run_id"] == context.run_id for row in rows
    )
    assert [row["record_id"] for row in rows] == [f"{context.batch_id}:{i}" for i in range(1, 9)]
    assert all((row["year"], row["month"]) == (2024, 1) for row in rows)
    assert rows[0]["carrier_name"] == "Test Carrier A"
    assert rows[0]["cancelled"] is False
    assert rows[6]["arr_delay_minutes"] is None and rows[6]["arrival_eligible"] is False

    # Gold should include late arrivals in its denominator and keep early delays signed.
    eligible = [row for row in rows if row["arrival_eligible"]]
    assert len(eligible) == result.counts["arrival_eligible_count"] == 5
    assert result.counts["arrival_excluded_count"] == 3
    assert sum(row["arr_delay_minutes"] < 15 for row in eligible) == 3
    assert sum(row["arr_delay_minutes"] for row in eligible) == 112
    assert sum(row["cancelled"] for row in rows) / len(rows) == 0.125
    assert sum(row["arr_delay_minutes"] for row in eligible) / len(eligible) == 22.4

    rejects = [json.loads(line) for line in (output / "rejected.jsonl").read_text().splitlines()]
    assert [row["record_ordinal"] for row in rejects] == [9, 10]
    assert rejects[0]["row"]["FlightDate"] == "2024-01-10"
    assert rejects[0]["reasons"] == ["INVALID_Cancelled"]
    assert json.loads(table.schema.metadata[b"reference_hashes"]) == result.reference_hashes
    assert len(result.files) == len(store.objects) == 4  # Two references, quarantine, Silver.
    for output_file in result.files:
        data = store.objects[output_file.key]
        assert hashlib.sha256(data).hexdigest() == output_file.sha256
        assert len(data) == output_file.size_bytes


@pytest.mark.parametrize(
    "field,value,reason",
    [
        ("FlightDate", None, "MISSING_FLIGHT_DATE"),
        ("OriginAirportID", -1, "INVALID_OriginAirportID"),
        ("Cancelled", None, "INVALID_Cancelled"),
        ("Diverted", 2.0, "INVALID_Diverted"),
        ("ArrDelay", float("nan"), "NONFINITE_ArrDelay"),
        ("ArrDelay", float("inf"), "NONFINITE_ArrDelay"),
    ],
)
def test_bad_values_are_quarantined_as_valid_json(prepared, store, field, value, reason):
    """Reject the first row, keep the second, and retain valid JSON evidence."""
    context, path, descriptor = prepared
    rows = pq.ParquetFile(path).read().to_pylist()[:2]
    rows[0][field] = value
    descriptor = rewrite_bronze(path, descriptor, rows)
    result = read_bronze(context, path, descriptor)
    rejection = next(f for f in result.files if f.layer == "quarantine")

    def reject_nonstandard_number(text):
        raise AssertionError(f"Not a standard JSON value: {text}")

    entry = json.loads(store.objects[rejection.key], parse_constant=reject_nonstandard_number)
    assert reason in entry["reasons"]
    assert result.counts["silver_records"] == result.counts["rejected_silver_records"] == 1
    if isinstance(value, float) and not math.isfinite(value):
        assert entry["row"][field] == str(value)


def test_wrong_month_stops_the_file_before_upload(prepared, store):
    """The design contract rejects a wrong monthly file as a whole."""
    context, path, descriptor = prepared
    rows = pq.ParquetFile(path).read().to_pylist()
    rows[-1]["FlightDate"] = date(2024, 2, 1)
    descriptor = rewrite_bronze(path, descriptor, rows)
    with pytest.raises(InputError, match="outside 2024-01"):
        read_bronze(context, path, descriptor)
    assert store.objects == {}


@pytest.mark.parametrize("problem", ["checksum", "lineage", "schema", "row_count"])
def test_wrong_bronze_input_is_not_uploaded(prepared, store, problem):
    """An expected checksum, schema, row count, and original lineage protect the handoff."""
    context, path, descriptor = prepared
    rows = pq.ParquetFile(path).read().to_pylist()
    error = InputError
    if problem == "checksum":
        descriptor = replace(descriptor, sha256="wrong")
    elif problem == "lineage":
        rows[0]["batch_id"] = "another-batch"
        descriptor = rewrite_bronze(path, descriptor, rows)
    elif problem == "schema":
        schema = pq.read_schema(path)
        schema = schema.remove(schema.get_field_index("ArrDelay"))
        descriptor = rewrite_bronze(path, descriptor, rows, schema)
    else:
        descriptor = replace(descriptor, row_count=999)
        error = ReconciliationError
    with pytest.raises(error):
        read_bronze(context, path, descriptor)
    assert store.objects == {}


@pytest.mark.parametrize("contents", [None, "Code,Description\n1,A\n1,B\n", "Code,Description\n"])
def test_missing_duplicate_or_empty_references_fail(prepared, store, contents):
    """A missing or ambiguous reference snapshot must stop the run."""
    context, path, descriptor = prepared
    reference = context.config.source.reference_dir / "carriers.csv"
    if contents is None:
        reference.unlink()
    else:
        reference.write_text(contents)
    with pytest.raises(ReferenceError_):
        read_bronze(context, path, descriptor)
    assert store.objects == {}


def test_unknown_labels_keep_flights_and_report_counts(prepared, store):
    """All-null labels still have string types and do not change the accepted count."""
    context, path, descriptor = prepared
    for name in ("carriers.csv", "airports.csv"):
        (context.config.source.reference_dir / name).write_text(
            "Code,Description\n999,Unknown test ID\n"
        )
    result = read_bronze(context, path, descriptor)
    assert result.counts["silver_records"] == 8
    assert result.counts["unmatched_carrier_records"] == 8
    assert result.counts["unmatched_origin_airport_records"] == 8
    assert result.counts["unmatched_dest_airport_records"] == 8
    assert len(result.warnings) == 3


def test_all_valid_input_still_uploads_empty_quarantine(prepared, store):
    """No rejected rows must not cause a missing-file upload error."""
    context, path, descriptor = prepared
    rows = pq.ParquetFile(path).read().to_pylist()[:8]
    descriptor = rewrite_bronze(path, descriptor, rows)
    result = read_bronze(context, path, descriptor)
    reject = next(f for f in result.files if f.layer == "quarantine")
    assert reject.row_count == 0
    assert store.objects[reject.key] == b""


def test_all_rejected_input_keeps_evidence_but_no_silver_upload(prepared, store):
    """Empty accepted chunks retain a schema, while the whole stage reports failure."""
    context, path, descriptor = prepared
    rows = pq.ParquetFile(path).read().to_pylist()
    for row in rows:
        row["Cancelled"] = 2.0
    descriptor = rewrite_bronze(path, descriptor, rows)
    with pytest.raises(InputError, match="All records were rejected"):
        read_bronze(context, path, descriptor)
    assert any(key.startswith("quarantine/") for key in store.objects)
    assert not any(key.startswith("silver/") for key in store.objects)
    table = pq.ParquetFile(
        context.config.runtime.temp_dir / context.run_id / "silver" / SILVER_FILENAME
    ).read()
    assert table.num_rows == 0 and table.schema.remove_metadata() == SILVER_SCHEMA


def test_output_directory_cannot_be_reused(prepared, tmp_path):
    """A second attempt must not append old rejects or overwrite the first Parquet."""
    context, path, _ = prepared
    output = tmp_path / "silver"
    write_silver(context, output, path)
    before = (output / "rejected.jsonl").read_bytes()
    with pytest.raises(StorageError):
        write_silver(context, output, path)
    assert (output / "rejected.jsonl").read_bytes() == before


def test_input_change_after_conversion_stops_uploads(prepared, store, monkeypatch):
    """Detect another process changing Bronze before derived objects are uploaded."""
    context, path, descriptor = prepared
    original = silver_module.write_silver

    def write_then_change(*args):
        result = original(*args)
        with path.open("ab") as handle:
            handle.write(b"changed")
        return result

    monkeypatch.setattr(silver_module, "write_silver", write_then_change)
    with pytest.raises(InputError, match="changed during"):
        read_bronze(context, path, descriptor)
    assert store.objects == {}


def test_upload_failure_is_not_success(prepared, store, monkeypatch):
    """Allow evidence uploads, fail Silver, and check that the error reaches the caller."""
    context, path, descriptor = prepared
    original = store.put_file

    def fail_silver(local_path, key):
        if key.startswith("silver/"):
            raise StorageError("Simulated upload failure")
        return original(local_path, key)

    monkeypatch.setattr(store, "put_file", fail_silver)
    with pytest.raises(StorageError, match="Simulated"):
        read_bronze(context, path, descriptor)
    assert not any(key.startswith("silver/") for key in store.objects)


def test_existing_reference_snapshots_are_verified_and_reused(prepared, store):
    """A shared reference version is reused only when its stored bytes match."""
    context, path, descriptor = prepared
    for kind, filename in silver_module.REFERENCE_FILES.items():
        source = context.config.source.reference_dir / filename
        store.objects[reference_key(kind, file_sha256(source))] = source.read_bytes()
    result = read_bronze(context, path, descriptor)
    assert len(store.objects) == 4
    assert len(result.reference_hashes) == 2