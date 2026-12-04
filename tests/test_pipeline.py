"""Checking the existing CLI-to-Gold path with real processing and fake storage."""

import hashlib
import json
from dataclasses import replace
from pathlib import Path

import pyarrow.parquet as pq
import pytest

import re
from airline_lake.catalog import Catalog
import airline_lake.config as config_module
import airline_lake.gold as gold_module
import airline_lake.ingest as ingest_module
import airline_lake.pipeline as pipeline_module
import airline_lake.silver as silver_module
from airline_lake.cli import main
from airline_lake.errors import StorageError
from airline_lake.storage import ObjectInfo

ROOT = Path(__file__).resolve().parents[1]
FIXTURE = ROOT / "tests/fixtures/flights_tiny.csv"


class MemoryStore:
    """Replace Garage only. Stage processing and Parquet files remain real."""

    def __init__(self):
        self.objects = {}

    def put_file(self, path, key):
        """Retain uploaded bytes and return the descriptor stages expect."""
        if key in self.objects:
            raise StorageError("Object already exists")
        data = Path(path).read_bytes()
        self.objects[key] = data
        return ObjectInfo(key, len(data), hashlib.sha256(data).hexdigest())

    def stat(self, key):
        """Allow existing Raw and reference objects to be recognized."""
        data = self.objects.get(key)
        return None if data is None else ObjectInfo(key, len(data))

    def sha256(self, key):
        """Let stages verify a previously stored object."""
        return hashlib.sha256(self.objects[key]).hexdigest()


@pytest.fixture
def prepared(tmp_path, monkeypatch):
    """Use fixture references and keep all output inside this test's directory."""
    config = config_module.load_config(ROOT / "config/project.yml")
    config = replace(
        config,
        source=replace(
            config.source, schema=ROOT / "config/schemas/flights_v1.yml",
            reference_dir=ROOT / "tests/fixtures/references",
        ),
        runtime=replace(config.runtime, temp_dir=tmp_path / "runs"),
        #Tests must never write to the project's working catalog or lock.
        catalog=replace(
            config.catalog, path=tmp_path / "catalog.sqlite",
            lock_path=tmp_path / "pipeline.lock",
        ),
    )
    monkeypatch.setattr(config_module, "load_config", lambda path: config)
    store = MemoryStore()

    #The pipeline now verifies stored outputs and uploads a manifest too.
    for module in (ingest_module, silver_module, gold_module, pipeline_module):
        monkeypatch.setattr(module, "ObjectStore", lambda config: store)

    return config, store


def command(period):
    """Use the existing ingest arguments without adding another command."""
    return ["ingest", "--file", str(FIXTURE), "--period", period]


def test_cli_reaches_real_gold_outputs(prepared, capsys):
    """Check Gold values, the uploaded report, and the official publication."""
    config, store = prepared
    assert main(command("2024-01")) == 0
    result = json.loads(capsys.readouterr().out)
    assert result["status"] == "SUCCEEDED"
    assert result["counts"]["source_records"] == 11
    assert result["counts"]["bronze_records"] == 10
    assert result["counts"]["silver_records"] == 8

    #The CLI now returns layer/dataset names mapped to stored object keys.
    outputs = {
        name: key for name, key in result["outputs"].items()
        if name.startswith("gold/")
    }
    assert set(outputs) == {
        "gold/monthly_carrier", "gold/monthly_origin_airport",
        "gold/monthly_destination_airport", "gold/monthly_route",
    }
    for name, key in outputs.items():
        dataset = name.split("/", 1)[1]
        path = config.runtime.temp_dir / result["run_id"] / "gold" / f"{dataset}.parquet"
        assert path.read_bytes() == store.objects[key]
        rows = pq.ParquetFile(path).read().to_pylist()
        assert len(rows) == result["counts"][f"{dataset}_rows"] == 3
        assert sum(r["flight_count"] for r in rows) == 8
        assert sum(r["cancelled_count"] for r in rows) == 1
        assert sum(r["arrival_eligible_count"] for r in rows) == 5
        assert sum(r["ontime_arrival_count"] for r in rows) == 3
        assert sum(r["arrival_delay_sum"] for r in rows) == pytest.approx(112)

    report = json.loads(store.objects[result["report_uri"]])
    assert report["run_id"] == result["run_id"]
    assert report["counts"] == result["counts"]

    catalog = Catalog(config.catalog.path)
    try:
        publication = catalog.get_publication(config.source.id, "2024-01")
        assert publication["run_id"] == result["run_id"]
    finally:
        catalog.close()

    #Exercise the operator's status command against the real test catalog.
    assert main(["status", "--run", result["run_id"]]) == 0
    status = json.loads(capsys.readouterr().out)
    assert status["status"] == "SUCCEEDED"
    assert status["report_uri"] == result["report_uri"]


@pytest.mark.parametrize("period", ["bad-period", "2024-13", "2024-02"])
def test_cli_rejects_invalid_or_wrong_month(prepared, capsys, period):
    """Invalid syntax, invalid month, and dates outside the month must fail."""
    _, store = prepared
    assert main(command(period)) == 2
    output = capsys.readouterr()
    assert "INPUT:" in output.err and not output.out
    assert not any(key.startswith("gold/") for key in store.objects)


def test_cli_does_not_report_success_when_gold_fails(prepared, capsys, monkeypatch):
    """A Gold failure returns an error, records FAILED, and publishes nothing."""
    config, _ = prepared

    def fail(*args):
        """Simulate a storage failure at the Gold stage."""
        raise StorageError("Simulated Gold failure")

    monkeypatch.setattr(pipeline_module, "aggregate", fail)
    monkeypatch.setattr(pipeline_module, "new_run_id", lambda: "failed-gold-run")

    assert main(command("2024-01")) == 1
    output = capsys.readouterr()
    assert "Simulated Gold failure" in output.err and not output.out
    assert "failed-gold-run" in output.err

    status = pipeline_module.run_status(config, "failed-gold-run")
    assert status["status"] == "FAILED"
    assert status["error_code"] == "STORAGE"

    catalog = Catalog(config.catalog.path)
    try:
        assert catalog.get_publication(config.source.id, "2024-01") is None
    finally:
        catalog.close()

def test_cli_retries_after_correcting_the_month(prepared, capsys):
    """Regression: a wrong-month attempt must not block the corrected retry."""
    config, _ = prepared
    assert main(command("2024-02")) == 2
    failed = capsys.readouterr()
    assert not failed.out

    #The error must identify a failed run that can actually be inspected.
    match = re.search(r"\(run ([0-9a-f]{32});", failed.err)
    assert match is not None, failed.err
    failed_run_id = match.group(1)
    status = pipeline_module.run_status(config, failed_run_id)
    assert status["status"] == "FAILED"
    assert status["error_code"] == "INPUT"

    assert main(command("2024-01")) == 0
    result = json.loads(capsys.readouterr().out)
    assert result["status"] == "SUCCEEDED"
    assert result["period"] == "2024-01"
    assert result["counts"]["silver_records"] == 8

    catalog = Catalog(config.catalog.path)
    try:
        assert catalog.get_publication(config.source.id, "2024-02") is None
        publication = catalog.get_publication(config.source.id, "2024-01")
        assert publication["run_id"] == result["run_id"]
    finally:
        catalog.close()


def test_cli_skips_published_input(prepared, capsys):
    """A repeated published input keeps the original outputs and publication."""
    config, store = prepared
    assert main(command("2024-01")) == 0
    first = json.loads(capsys.readouterr().out)
    original_objects = dict(store.objects)

    assert main(command("2024-01")) == 0
    second = json.loads(capsys.readouterr().out)
    assert second["status"] == "SKIPPED"
    assert second["run_id"] != first["run_id"]
    assert second["published_run_id"] == first["run_id"]
    assert second["counts"] == first["counts"]
    assert store.objects == original_objects
    assert pipeline_module.run_status(config, second["run_id"])["status"] == "SKIPPED"