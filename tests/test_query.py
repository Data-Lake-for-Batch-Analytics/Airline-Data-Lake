"""Exercise published-file selection, real Parquet queries, and CSV export."""

import csv
from dataclasses import replace
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import airline_lake.config as config_module
import airline_lake.query as query_module
from airline_lake.catalog import Catalog
from airline_lake.cli import main
from airline_lake.context import OutputFile
from airline_lake.errors import StorageError
from airline_lake.gold import DATASETS
from airline_lake.identity import file_sha256

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def prepared(tmp_path, monkeypatch):
    """Publish two small months in SQLite and substitute only Garage downloads."""
    config = config_module.load_config(ROOT / "config/project.yml")
    config = replace(
        config,
        catalog=replace(config.catalog, path=tmp_path / "catalog.sqlite"),
        runtime=replace(config.runtime, temp_dir=tmp_path / "work"),
    )
    objects, downloads = {}, []
    catalog = Catalog(config.catalog.path)

    try:
        for month in (1, 2):
            period = f"2024-{month:02d}"
            run_id, batch_id = f"run-{month}", f"batch-{month}"
            catalog.register_batch(
                batch_id, config.source.id, f"hash-{month}", period
            )
            catalog.start_run(run_id, batch_id)
            outputs = []

            for dataset, keys in DATASETS.items():
                #Tiny synthetic Gold rows focus these tests on reading.
                row = {
                    "year": 2024,
                    "month": month,
                    "flight_count": 10 * month,
                    **{key: 100 + i for i, key in enumerate(keys)},
                }
                path = tmp_path / f"{month}-{dataset}.parquet"
                pq.write_table(pa.Table.from_pylist([row]), path)
                key = f"gold/{period}/{run_id}/{dataset}.parquet"
                objects[key] = path.read_bytes()
                outputs.append(OutputFile(
                    layer="gold",
                    dataset=dataset,
                    key=key,
                    sha256=file_sha256(path),
                    size_bytes=path.stat().st_size,
                    row_count=1,
                ))

            catalog.publish_run(run_id, outputs, period)
    finally:
        catalog.close()

    objects["gold/unpublished.parquet"] = b"Must never be read"

    class MemoryStore:
        """Download from memory without credentials or a running Garage."""

        def __init__(self, storage):
            """Accept the same configuration argument as ObjectStore."""

        def get_file(self, key, path):
            """Record the requested object and copy its bytes."""
            downloads.append(key)
            if key not in objects:
                raise StorageError(f"Missing object: {key}")
            Path(path).write_bytes(objects[key])

    monkeypatch.setattr(config_module, "load_config", lambda path: config)
    monkeypatch.setattr(query_module, "ObjectStore", MemoryStore)
    return config, objects, downloads


def command(template="carrier_summary", start="2024-01", end="2024-02"):
    """Build the existing query arguments without invoking a shell."""
    return [
        "query", "--template", template,
        "--from", start, "--to", end,
    ]


@pytest.mark.parametrize("template,dataset", [
    ("carrier_summary", "monthly_carrier"),
    ("origin_airport_summary", "monthly_origin_airport"),
    ("destination_airport_summary", "monthly_destination_airport"),
    ("route_summary", "monthly_route"),
])
def test_export_uses_only_published_dataset(
    prepared, tmp_path, template, dataset
):
    """Each choice exports its published months, preserving monthly rows."""
    config, _, downloads = prepared
    output = tmp_path / "results.csv"

    assert main(command(template) + ["--out", str(output)]) == 0
    with output.open(newline="", encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))

    assert [r["month"] for r in rows] == ["1", "2"]
    assert [r["flight_count"] for r in rows] == ["10", "20"]
    assert downloads == [
        f"gold/2024-{m:02d}/run-{m}/{dataset}.parquet"
        for m in (1, 2)
    ]
    assert list(config.runtime.temp_dir.iterdir()) == []


def test_preview_respects_month_range(prepared, capfd):
    """Screen output uses only the requested month without needing an export."""
    _, _, downloads = prepared
    assert main(command(start="2024-02")) == 0

    output = capfd.readouterr().out
    assert "flight_count" in output and "1 rows available" in output
    assert downloads == ["gold/2024-02/run-2/monthly_carrier.parquet"]


@pytest.mark.parametrize("args", [
    command(template="unknown"),
    command(start="bad-date"),
    command(start="2024-02", end="2024-01"),
])
def test_bad_arguments_fail_before_download(prepared, capfd, args):
    """Invalid choices or ranges produce an error without storage work."""
    assert main(args) == 2
    assert "INPUT:" in capfd.readouterr().err
    assert prepared[2] == []


def test_missing_month_does_not_export_partial_range(prepared, tmp_path):
    """An unpublished month must not silently produce partial results."""
    output = tmp_path / "results.csv"
    assert main(command(end="2024-03") + ["--out", str(output)]) == 2
    assert not output.exists()
    assert prepared[2] == []


def test_missing_catalog_is_not_created(prepared):
    """A query cannot create an empty catalog and pretend processing happened."""
    config, _, _ = prepared
    config.catalog.path.unlink()

    assert main(command()) == 2
    assert not config.catalog.path.exists()


def test_existing_export_is_preserved(prepared, tmp_path):
    """An existing file must survive an accidental reuse of --out."""
    output = tmp_path / "results.csv"
    output.write_text("keep this", encoding="utf-8")

    assert main(command() + ["--out", str(output)]) == 2
    assert output.read_text(encoding="utf-8") == "keep this"


@pytest.mark.parametrize("corrupt", [False, True])
def test_unreadable_object_fails_cleanly(
    prepared, tmp_path, capfd, corrupt
):
    """Missing or corrupt published objects fail without a successful export."""
    config, objects, _ = prepared
    key = "gold/2024-01/run-1/monthly_carrier.parquet"

    if corrupt:
        objects[key] = b"not parquet"
    else:
        del objects[key]

    output = tmp_path / "results.csv"
    assert main(command() + ["--out", str(output)]) == 1
    assert capfd.readouterr().err
    assert not output.exists()
    assert list(config.runtime.temp_dir.iterdir()) == []