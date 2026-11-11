"""Gold checks use real bronze/silver files and small, hand checkable results."""

import json
import os
import uuid
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from botocore.exceptions import BotoCoreError, ClientError

from airline_lake import gold
from airline_lake.catalog import Catalog
from airline_lake.config import load_config
from airline_lake.context import OutputFile, RunContext
from airline_lake.errors import InputError, ReconciliationError, StorageError
from airline_lake.identity import file_sha256, make_batch_id
from airline_lake.ingest import BRONZE_FILENAME, load_schema, write_bronze
from airline_lake.silver import SILVER_FILENAME, write_silver
from airline_lake.storage import ObjectInfo, ObjectStore, layer_prefix

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def prepared(tmp_path):
    """Use the existing CSV and explicitly fictional reference fixtures."""
    csv_path = ROOT / "tests/fixtures/flights_tiny.csv"
    config = load_config(ROOT / "config/project.yml")
    config = replace(
        config,
        source=replace(config.source, schema=ROOT / "config/schemas/flights_v1.yml",
                       reference_dir=ROOT / "tests/fixtures/references"),
        runtime=replace(config.runtime, temp_dir=tmp_path / "work", chunk_rows=2),
    )
    context = RunContext(config, "gold-test", make_batch_id(config.source.id, file_sha256(csv_path)),
                         2024, 1, "test", 1)
    bronze = tmp_path / "bronze"
    write_bronze(context, csv_path, load_schema(config.source.schema), bronze)
    silver = tmp_path / "silver"
    write_silver(context, silver, bronze / BRONZE_FILENAME)
    path = silver / SILVER_FILENAME
    descriptor = OutputFile("silver", "flights", "silver/test.parquet", file_sha256(path),
                            path.stat().st_size, 8)
    return context, path, descriptor


@pytest.fixture
def uploads(monkeypatch):
    """Mock only Garage; SQL, Parquet, checksums, and local files are real."""
    objects = {}

    def put_file(path, key):
        """Capture the uploaded bytes locally and return a storage-style descriptor."""
        assert key not in objects
        objects[key] = path.read_bytes()
        return ObjectInfo(key, path.stat().st_size, file_sha256(path))

    monkeypatch.setattr(gold, "ObjectStore", lambda config: SimpleNamespace(put_file=put_file))
    return objects


def rewrite(path, descriptor, rows):
    """Keep the Silver contract while constructing a deliberate test case."""
    table = pa.Table.from_pylist(rows, schema=pq.read_schema(path))
    pq.write_table(table, path)
    return replace(descriptor, sha256=file_sha256(path), size_bytes=path.stat().st_size,
                   row_count=len(rows))


@pytest.mark.parametrize("dataset,keys,expected_keys", [
    ("monthly_carrier", ("carrier_id",), [(19790,), (19805,), (19393,)]),
    ("monthly_origin_airport", ("origin_airport_id",), [(10397,), (11298,), (13930,)]),
    ("monthly_destination_airport", ("dest_airport_id",), [(12892,), (13930,), (10397,)]),
    ("monthly_route", ("origin_airport_id", "dest_airport_id"),
     [(10397, 12892), (11298, 13930), (13930, 10397)]),
])
def test_four_groupings_and_metrics(prepared, tmp_path, dataset, keys, expected_keys):
    """Check each Gold grouping against independently calculated fixture results.
    
    Verify grouping IDs, counts, percentages, signed mean delay, and lineage.
    Parameterization runs this check separately for all four datasets.
    """
    context, path, descriptor = prepared
    output = tmp_path / "gold"
    result = gold.write_gold(context, output, path, descriptor)
    table = pq.ParquetFile(output / f"{dataset}.parquet").read()
    rows = {tuple(row[k] for k in keys): row for row in table.to_pylist()}
    assert set(rows) == set(expected_keys)
    #Independent answers from the eight accepted fixture flights.
    expected = [(3, 0, 3, 2, 17, 0, 0), (3, 1, 1, 0, 95, 1, 0), (2, 0, 1, 1, 0, 0, 1)]
    for key, (flights, cancelled, eligible, ontime, delay, diverted, missing) in zip(
        expected_keys, expected
    ):
        row = rows[key]
        assert (row["flight_count"], row["cancelled_count"], row["arrival_eligible_count"],
                row["ontime_arrival_count"], row["arrival_delay_sum"],
                row["diverted_excluded_count"], row["missing_delay_excluded_count"]) == (
                    flights, cancelled, eligible, ontime, delay, diverted, missing)
        assert row["arrival_excluded_count"] == flights - eligible
        assert row["cancellation_pct"] == pytest.approx(100 * cancelled / flights)
        assert row["ontime_arrival_pct"] == pytest.approx(100 * ontime / eligible)
        assert row["mean_arrival_delay_minutes"] == pytest.approx(delay / eligible)
        assert (row["year"], row["month"], row["batch_id"], row["run_id"]) == (
            2024, 1, context.batch_id, context.run_id)
    assert result.counts[f"{dataset}_rows"] == 3
    assert result.counts["silver_records"] == 8
    assert json.loads(table.schema.metadata[b"reference_hashes"]) == result.reference_hashes
    assert table.schema.metadata[b"silver_sha256"].decode() == descriptor.sha256


def test_zero_denominator_exclusion_order_and_reverse_routes(prepared, tmp_path):
    """Check metric boundaries and keep opposite route directions separate.
    
    Overlapping exclusions must count cancellation first, then diversion, then missing delay.
    No eligible arrivals mean null arrival rates. Early arrivals retain negative delays, and
    a delay of exactly 15 minutes is not on time.
    """
    context, path, descriptor = prepared
    base = pq.ParquetFile(path).read().to_pylist()[0]
    rows = []
    for i, (cancelled, diverted, delay) in enumerate(
        [(True, True, 99), (False, True, None), (False, False, None),
         (False, False, -10), (False, False, 15)], start=1
    ):
        rows.append(base | {
            "origin_airport_id": 10 if i <= 3 else 20,
            "dest_airport_id": 20 if i <= 3 else 10,
            "origin_airport_name": None, "dest_airport_name": None,
            "cancelled": cancelled, "diverted": diverted, "arr_delay_minutes": delay,
            "arrival_eligible": i > 3, "record_id": f"{context.batch_id}:{i}",
        })
    descriptor = rewrite(path, descriptor, rows)
    output = tmp_path / "gold"
    gold.write_gold(context, output, path, descriptor)
    a, b = pq.ParquetFile(output / "monthly_route.parquet").read().to_pylist()
    assert (a["origin_airport_id"], a["dest_airport_id"]) == (10, 20)
    assert (b["origin_airport_id"], b["dest_airport_id"]) == (20, 10)
    assert a["origin_airport_name"] is None
    assert (a["cancelled_count"], a["diverted_excluded_count"],
            a["missing_delay_excluded_count"]) == (1, 1, 1)
    assert a["ontime_arrival_pct"] is None and a["mean_arrival_delay_minutes"] is None
    assert a["arrival_delay_sum"] == 0
    assert b["ontime_arrival_pct"] == 50 and b["mean_arrival_delay_minutes"] == 2.5


@pytest.mark.parametrize("problem", ["checksum", "rows", "empty", "month", "run", "eligibility"])
def test_bad_handoff_never_uploads(prepared, uploads, problem):
    """Reject an invalid Silver handoff before uploading any gold files.
    
    Each case introduces one problem. This includes a wrong checksum, incorrect row count,
    empty input, wrong month, foreign run ID, or inconsistent eligibility.
    """
    context, path, descriptor = prepared
    rows = pq.ParquetFile(path).read().to_pylist()
    error = InputError
    if problem == "checksum":
        descriptor = replace(descriptor, sha256="wrong")
    elif problem == "rows":
        descriptor = replace(descriptor, row_count=999)
        error = ReconciliationError
    else:
        if problem == "empty":
            rows = []
        elif problem == "month":
            rows[0]["month"] = 2
        elif problem == "run":
            rows[0]["run_id"] = "another-run"
        else:
            rows[0]["arrival_eligible"] = False
        descriptor = rewrite(path, descriptor, rows)
    with pytest.raises(error):
        gold.aggregate(context, path, descriptor)
    assert not uploads


def test_uploads_and_catalog_handoff(prepared, uploads):
    """Confirm that Gold returns four descriptors compatible with the catalog.
    
    Use mocked uploads and a real in-memory SQLite catalog to publish Silver
    and Gold together, and then verify each Gold dataset that can be retrieved separately.
    This doesn't test a real Garage connection.
    """
    context, path, descriptor = prepared
    result = gold.aggregate(context, path, descriptor)
    assert result.stage == "gold" and len(uploads) == len(result.files) == 4
    catalog = Catalog(":memory:")
    try:
        catalog.register_batch(context.batch_id, context.config.source.id, "test-csv-hash", "2024-01")
        catalog.start_run(context.run_id, context.batch_id)
        catalog.record_reference_hashes(context.run_id, result.reference_hashes)
        catalog.publish_run(context.run_id, [descriptor, *result.files], "2024-01")
        for output in result.files:
            assert output.layer == "gold" and output.row_count == 3
            assert output.size_bytes == len(uploads[output.key])
            assert catalog.published_files(context.config.source.id, "2024-01", "2024-01",
                                           "gold", output.dataset) == {"2024-01": [output.key]}
    finally:
        catalog.close()


def test_output_directory_cannot_be_reused(prepared, tmp_path):
    """Prevent a second attempt from overwriting an existing Gold directory.
    
    The repeated call must raise an error and leave the previously written carrier
    summary unchanged.
    """
    context, path, descriptor = prepared
    output = tmp_path / "gold"
    gold.write_gold(context, output, path, descriptor)
    before = file_sha256(output / "monthly_carrier.parquet")
    with pytest.raises(StorageError):
        gold.write_gold(context, output, path, descriptor)
    assert file_sha256(output / "monthly_carrier.parquet") == before


def test_upload_failure_reaches_caller(prepared, monkeypatch):
    """Confirm an upload failure raises an error instead of returning success."""
    def fail(path, key):
        """Simulate a storage failure without contacting Garage."""
        raise StorageError("Simulated upload failure")

    monkeypatch.setattr(gold, "ObjectStore", lambda config: SimpleNamespace(put_file=fail))
    with pytest.raises(StorageError, match="Simulated"):
        gold.aggregate(*prepared)


@pytest.mark.integration
@pytest.mark.skipif(os.environ.get("RUN_GARAGE_TESTS") != "1", reason="Needs configured Garage")
def test_gold_garage_roundtrip(prepared, tmp_path, monkeypatch):
    """Use real uploads/downloads under isolated keys, and clean only those keys."""
    context, path, descriptor = prepared
    store = ObjectStore(context.config.storage)
    prefix = f"_test/{uuid.uuid4().hex}/"
    monkeypatch.setattr(gold, "layer_prefix", lambda *args: prefix + layer_prefix(*args))
    keys = [prefix + layer_prefix("gold", name, 2024, 1, context.run_id) + "part-00001.parquet"
            for name in gold.DATASETS]
    try:
        result = gold.aggregate(context, path, descriptor)
        for output in result.files:
            back = tmp_path / f"{output.dataset}.parquet"
            store.get_file(output.key, back)
            assert file_sha256(back) == output.sha256
            assert pq.ParquetFile(back).metadata.num_rows == output.row_count
    finally:
        errors = []
        for key in keys:
            try:
                store._s3.delete_object(Bucket=store.bucket, Key=key)
            except (BotoCoreError, ClientError) as exc:
                errors.append(type(exc).__name__)
        if errors:
            pytest.fail("Gold test cleanup failed: " + ", ".join(errors))