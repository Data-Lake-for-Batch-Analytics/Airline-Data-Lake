"""Checking the existing CLI-to-Gold path with real processing and fake storage."""

import hashlib
import json
from dataclasses import replace
from pathlib import Path

import pyarrow.parquet as pq
import pytest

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
    )
    monkeypatch.setattr(config_module, "load_config", lambda path: config)
    store = MemoryStore()
    for module in (ingest_module, silver_module, gold_module):
        monkeypatch.setattr(module, "ObjectStore", lambda config: store)
    return store


def command(period):
    """Use the existing ingest arguments without adding another command."""
    return ["ingest", "--file", str(FIXTURE), "--period", period]


def test_cli_reaches_real_gold_outputs(prepared, capsys):
    """Check saved/uploaded outputs and independently expected fixture totals."""
    assert main(command("2024-01")) == 0
    result = json.loads(capsys.readouterr().out)
    assert result["status"] == "OUTPUTS_READY" and result["published"] is False
    assert result["counts"]["source_records"] == 11
    assert result["counts"]["bronze_records"] == 10
    assert result["counts"]["silver_records"] == 8
    assert len(result["gold_files"]) == 4
    for output in result["gold_files"].values():
        path = Path(output["local_path"])
        assert path.read_bytes() == prepared.objects[output["object_key"]]
        rows = pq.ParquetFile(path).read().to_pylist()
        assert len(rows) == output["row_count"] == 3
        assert sum(r["flight_count"] for r in rows) == 8
        assert sum(r["cancelled_count"] for r in rows) == 1
        assert sum(r["arrival_eligible_count"] for r in rows) == 5
        assert sum(r["ontime_arrival_count"] for r in rows) == 3
        assert sum(r["arrival_delay_sum"] for r in rows) == pytest.approx(112)


@pytest.mark.parametrize("period", ["bad-period", "2024-13", "2024-02"])
def test_cli_rejects_invalid_or_wrong_month(prepared, capsys, period):
    """Invalid syntax, invalid month, and dates outside the month must fail."""
    assert main(command(period)) == 2
    output = capsys.readouterr()
    assert "INPUT:" in output.err and not output.out
    assert not any(key.startswith("gold/") for key in prepared.objects)


def test_cli_does_not_report_success_when_gold_fails(prepared, capsys, monkeypatch):
    """A stage failure must reach the CLI as a nonzero exit, without success JSON."""
    def fail(*args):
        raise StorageError("Simulated Gold failure")

    monkeypatch.setattr(pipeline_module, "aggregate", fail)
    assert main(command("2024-01")) == 1
    output = capsys.readouterr()
    assert "Simulated Gold failure" in output.err and not output.out