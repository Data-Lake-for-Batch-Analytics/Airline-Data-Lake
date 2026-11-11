"""Talks to the real Garage container."""

import json
import os
import shutil
import uuid
from dataclasses import replace
from pathlib import Path

import pyarrow.parquet as pq
import pytest

import airline_lake.ingest as ingest_module
import airline_lake.silver as silver_module
from airline_lake.config import load_config
from airline_lake.context import RunContext
from airline_lake.identity import file_sha256, make_batch_id
from airline_lake.ingest import BRONZE_FILENAME, ingest
from airline_lake.silver import REFERENCE_FILES, SILVER_FILENAME, read_bronze, reference_key
from airline_lake.storage import ObjectStore, layer_prefix, quarantine_key, raw_key

ROOT = Path(__file__).resolve().parents[1]
FIXTURE = ROOT / "tests/fixtures/flights_tiny.csv"

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        os.environ.get("RUN_GARAGE_TESTS") != "1",
        reason="Set RUN_GARAGE_TESTS=1 to test against your configured Garage",
    ),
]


@pytest.fixture
def garage_objects():
    """Supply real storage and clean up only keys registered by this test.

    Register each key before its upload so cleanup also handles an upload that
    reaches Garage but then fails verification. A fresh UUID keeps test data
    separate from normal runs and other tests. Cleanup errors fail the test.
    """
    store = ObjectStore(load_config(ROOT / "config/project.yml").storage)
    keys = []
    try:
        yield store, keys
    finally:
        errors = []
        for key in keys:
            try:
                # The existing integration test already uses the client here.
                # Keep deletion in test cleanup, outside production ingestion.
                store._s3.delete_object(Bucket=store.bucket, Key=key)
            except Exception as exc:
                # Attempt every key even if one deletion fails. Do not include
                # server responses or credentials in our cleanup summary.
                errors.append(f"{key}: {type(exc).__name__}")
        if errors:
            pytest.fail("Could not remove test objects: " + "; ".join(errors))


def test_garage_roundtrip(tmp_path, garage_objects):
    """Check that the real storage adapter preserves an uploaded file's bytes."""
    store, keys = garage_objects
    key = f"_test/{uuid.uuid4().hex}/flights_tiny.csv"
    keys.append(key)
    info = store.put_file(FIXTURE, key)
    assert info.size_bytes == FIXTURE.stat().st_size
    assert info.sha256 == file_sha256(FIXTURE)

    back = tmp_path / "back.csv"
    store.get_file(key, back)
    assert back.read_bytes() == FIXTURE.read_bytes()


def test_bronze_ingestion_in_garage(tmp_path, monkeypatch, garage_objects):
    """Run real ingestion, download all three outputs, and check their contents.

    Only the destination paths are redirected to a unique test prefix. CSV
    conversion, the storage adapter, uploads, and downloads are all real.
    """
    store, keys = garage_objects
    config = load_config(ROOT / "config/project.yml")
    config = replace(
        config,
        source=replace(config.source, schema=ROOT / "config/schemas/flights_v1.yml"),
        runtime=replace(config.runtime, temp_dir=tmp_path / "work", chunk_rows=2),
    )
    run_id = uuid.uuid4().hex
    prefix = f"_test/{run_id}/"
    context = RunContext(
        config=config,
        run_id=run_id,
        batch_id=make_batch_id(config.source.id, file_sha256(FIXTURE)),
        year=2024,
        month=1,
        code_version="integration-test",
        schema_version=1,
    )

    # Redirect all output paths, especially Raw: its normal key is based on
    # content and could already belong to another developer using this fixture.
    monkeypatch.setattr(ingest_module, "raw_key", lambda *args: prefix + raw_key(*args))
    monkeypatch.setattr(ingest_module, "layer_prefix", lambda *args: prefix + layer_prefix(*args))
    monkeypatch.setattr(
        ingest_module,
        "quarantine_key",
        lambda run_id, stage: prefix + quarantine_key(run_id, stage),
    )
    expected_keys = {
        "raw": prefix + raw_key(2024, 1, context.batch_id),
        "quarantine": prefix + quarantine_key(run_id, "bronze"),
        "bronze": prefix + layer_prefix("bronze", "flights", 2024, 1, run_id) + BRONZE_FILENAME,
    }
    keys.extend(expected_keys.values())

    result = ingest(context, FIXTURE)
    assert result.stage == "bronze"
    assert result.counts == {
        "source_records": 11,
        "bronze_records": 10,
        "parse_rejected_records": 1,
    }
    assert {file.layer: file.key for file in result.files} == expected_keys

    downloaded = {}
    for file in result.files:
        path = tmp_path / "downloads" / file.layer
        store.get_file(file.key, path)
        assert path.stat().st_size == file.size_bytes
        assert file_sha256(path) == file.sha256
        downloaded[file.layer] = path

    assert downloaded["raw"].read_bytes() == FIXTURE.read_bytes()
    parquet = pq.ParquetFile(downloaded["bronze"])
    table = parquet.read()
    assert table.num_rows == 10
    assert table.num_columns == 11
    assert parquet.metadata.num_row_groups == 5
    assert table["run_id"].to_pylist() == [run_id] * 10
    assert table.schema.metadata[b"code_version"] == b"integration-test"
    rejects = [json.loads(line) for line in downloaded["quarantine"].read_text().splitlines()]
    assert len(rejects) == 1
    assert rejects[0]["reasons"] == ["CAST_ArrDelay"]
    assert rejects[0]["original_values"]["ArrDelay"] == "abc"


def test_bronze_to_silver_in_garage(tmp_path, monkeypatch, garage_objects):
    """Upload Bronze, download it, run Silver, and read the real stored outputs.

    Reference labels are tiny local test fixtures. All Garage keys, including
    reference snapshots, are isolated under this test's own random prefix.
    """
    store, keys = garage_objects
    refs = tmp_path / "references"
    shutil.copytree(ROOT / "tests/fixtures/references", refs)
    config = load_config(ROOT / "config/project.yml")
    config = replace(
        config,
        source=replace(
            config.source, schema=ROOT / "config/schemas/flights_v1.yml", reference_dir=refs
        ),
        runtime=replace(config.runtime, temp_dir=tmp_path / "work", chunk_rows=2),
    )
    run_id = uuid.uuid4().hex
    prefix = f"_test/{run_id}/"
    context = RunContext(
        config,
        run_id,
        make_batch_id(config.source.id, file_sha256(FIXTURE)),
        2024,
        1,
        "integration-test",
        1,
    )

    monkeypatch.setattr(ingest_module, "raw_key", lambda *args: prefix + raw_key(*args))
    for module in (ingest_module, silver_module):
        monkeypatch.setattr(module, "layer_prefix", lambda *args: prefix + layer_prefix(*args))
        monkeypatch.setattr(
            module, "quarantine_key", lambda run_id, stage: prefix + quarantine_key(run_id, stage)
        )
    monkeypatch.setattr(silver_module, "reference_key", lambda *args: prefix + reference_key(*args))

    # Register every possible upload before running either stage, including
    # objects whose upload might finish before checksum verification fails.
    keys.extend(
        [
            prefix + raw_key(2024, 1, context.batch_id),
            prefix + layer_prefix("bronze", "flights", 2024, 1, run_id) + BRONZE_FILENAME,
            prefix + quarantine_key(run_id, "bronze"),
            prefix + quarantine_key(run_id, "silver"),
            prefix + layer_prefix("silver", "flights", 2024, 1, run_id) + SILVER_FILENAME,
        ]
    )
    for kind, filename in REFERENCE_FILES.items():
        keys.append(prefix + reference_key(kind, file_sha256(refs / filename)))

    bronze_result = ingest(context, FIXTURE)
    bronze_output = next(file for file in bronze_result.files if file.layer == "bronze")
    downloaded_bronze = tmp_path / "downloaded-bronze.parquet"
    store.get_file(bronze_output.key, downloaded_bronze)
    result = read_bronze(context, downloaded_bronze, bronze_output)
    assert result.counts["silver_records"] == 8
    assert result.counts["rejected_silver_records"] == 2
    assert result.counts["arrival_eligible_count"] == 5

    for file in result.files:
        back = tmp_path / "downloads" / (file.layer + "-" + file.dataset)
        store.get_file(file.key, back)
        assert file_sha256(back) == file.sha256
        assert back.stat().st_size == file.size_bytes
        if file.layer == "silver":
            table = pq.ParquetFile(back).read()
            assert table.num_rows == 8 and table.num_columns == 17
            assert table["batch_id"].to_pylist() == [context.batch_id] * 8
            assert table["run_id"].to_pylist() == [run_id] * 8
            assert json.loads(table.schema.metadata[b"reference_hashes"]) == result.reference_hashes
        elif file.layer == "quarantine":
            assert len(back.read_text().splitlines()) == 2
    assert {file.key for file in bronze_result.files + result.files} == set(keys)