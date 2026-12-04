import sqlite3
 
import pytest
 
from airline_lake.catalog import Catalog
from airline_lake.context import OutputFile
from airline_lake.errors import InputError, LakeError, PeriodConflictError

SOURCE = "bts"
 
 
# pytest gives each test that asks for `catalog` a fresh, empty catalog in a
# temporary folder, and closes it when the test is done.
@pytest.fixture
def catalog(tmp_path):
    cat = Catalog(tmp_path / "catalog.sqlite")
    yield cat
    cat.close()
 
 
def gold_file(run_id):
    return OutputFile(
        layer="gold",
        dataset="monthly_carrier",
        key=f"gold/monthly_carrier/year=2024/month=01/run={run_id}/part-00001.parquet",
        sha256="ab" * 32,
        size_bytes=100,
        row_count=3,
    )
 
 
def start(catalog, run_id, batch_id="batch1", period="2024-01"):
    catalog.register_batch(batch_id, SOURCE, f"sha-{batch_id}", period)
    catalog.start_run(run_id, batch_id)
 
 
def test_opening_creates_tables(tmp_path):
    """Make sure that when the catalog is opened, it creates the tables"""
    Catalog(tmp_path / "c.sqlite").close()
    db = sqlite3.connect(tmp_path / "c.sqlite")
    rows = db.execute("SELECT name FROM sqlite_master WHERE type = 'table'").fetchall()
    table_names = []
    for row in rows:
        table_names.append(row[0])
 
    assert "batch" in table_names
    assert "run" in table_names
    assert "output_file" in table_names
    assert "publication" in table_names
 
 
def test_reopening_keeps_data(tmp_path):
    """Make sure that the database stores persistently."""
    cat = Catalog(tmp_path / "c.sqlite")
    start(cat, "run1")
    cat.close()
    assert Catalog(tmp_path / "c.sqlite").get_run("run1")["status"] == "RUNNING"
 
 
def test_same_file_twice_is_refused_by_the_database(catalog):
    """Make sure that if the same file is attempted to be used twice for the same source and period, it is rejected."""
    sql = "INSERT INTO batch (batch_id, source_id, file_sha256, period) VALUES (?, ?, ?, ?)"
    catalog._db.execute(sql, ("b1", SOURCE, "same-sha", "2024-01"))
    with pytest.raises(sqlite3.IntegrityError):
        catalog._db.execute(sql, ("b2", SOURCE, "same-sha", "2024-01"))
 
 
def test_registering_a_retry_keeps_one_batch_row(catalog):
    catalog.register_batch("b1", SOURCE, "sha", "2024-01")
    catalog.register_batch("b1", SOURCE, "sha", "2024-01")
    assert catalog._db.execute("SELECT COUNT(*) FROM batch").fetchone()[0] == 1
 
 
def test_unpublished_batch_can_correct_its_month(catalog):
    """A failed, unpublished input can be retried under the correct month."""
    catalog.register_batch("b1", SOURCE, "sha", "2024-02", raw_uri="raw/feb.csv")
    catalog.start_run("failed-run", "b1")
    catalog.fail_run("failed-run", "INPUT")

    catalog.register_batch("b1", SOURCE, "sha", "2024-01", raw_uri="raw/jan.csv")

    # Correction updates the existing batch, including its Raw location.
    rows = catalog._db.execute("SELECT period, raw_uri FROM batch").fetchall()
    assert len(rows) == 1
    assert rows[0]["period"] == "2024-01"
    assert rows[0]["raw_uri"] == "raw/jan.csv"
    assert catalog.get_run("failed-run")["status"] == "FAILED"


def test_published_batch_cannot_change_its_month(catalog):
    """Correcting an unpublished input must not allow moving a publication."""
    catalog.register_batch("b1", SOURCE, "sha", "2024-01", raw_uri="raw/jan.csv")
    catalog.start_run("run1", "b1")
    catalog.publish_run("run1", [gold_file("run1")], "2024-01")

    with pytest.raises(InputError):
        catalog.register_batch("b1", SOURCE, "sha", "2024-02", raw_uri="raw/feb.csv")

    row = catalog._db.execute("SELECT period, raw_uri FROM batch").fetchone()
    assert row["period"] == "2024-01"
    assert row["raw_uri"] == "raw/jan.csv"
    assert catalog.get_publication(SOURCE, "2024-01")["run_id"] == "run1"
    assert catalog.get_publication(SOURCE, "2024-02") is None
 
 
def test_publish_makes_the_month_official(catalog):
    """Ensure that a successful run makes it official"""
    start(catalog, "run1")
    catalog.publish_run("run1", [gold_file("run1")], "2024-01", counts={"silver_records": 8})
 
    assert catalog.find_published_batch(SOURCE, "2024-01") == "batch1"
    run = catalog.get_run("run1")
    assert run["status"] == "SUCCEEDED"
    assert run["counts"] == {"silver_records": 8}
    assert catalog.published_files(SOURCE, "2024-01", "2024-12", "gold", "monthly_carrier") == {
        "2024-01": [gold_file("run1").key]
    }

def test_publishing_under_the_wrong_month_is_refused(catalog):
    # February already has an official run.
    start(catalog, "run1", batch_id="feb_batch", period="2024-02")
    catalog.publish_run("run1", [gold_file("run1")], "2024-02")

    # A January file shouldn't be able to replace it.
    start(catalog, "run2", batch_id="jan_batch", period="2024-01")
    with pytest.raises(LakeError):
        catalog.publish_run("run2", [gold_file("run2")], "2024-02")

    assert catalog.find_published_batch(SOURCE, "2024-02") == "feb_batch"
    assert catalog.find_published_batch(SOURCE, "2024-01") is None
    rows = catalog._db.execute("SELECT run_id FROM output_file").fetchall()
    assert len(rows) == 1
    assert rows[0][0] == "run1"
    assert catalog.get_run("run2")["status"] == "RUNNING"

def test_a_different_file_cannot_replace_a_published_month(catalog):
    # January is already published from one file.
    start(catalog, "run1", batch_id="jan_first_file")
    catalog.publish_run("run1", [gold_file("run1")], "2024-01")

    # A second, different January file must not replace it.
    start(catalog, "run2", batch_id="jan_second_file")
    with pytest.raises(PeriodConflictError):
        catalog.publish_run("run2", [gold_file("run2")], "2024-01")

    assert catalog.find_published_batch(SOURCE, "2024-01") == "jan_first_file"
    rows = catalog._db.execute("SELECT run_id FROM output_file").fetchall()
    assert len(rows) == 1
    assert rows[0][0] == "run1"
    assert catalog.get_run("run2")["status"] == "RUNNING"
 
def test_publish_is_all_or_nothing(catalog):
    start(catalog, "run1")
    catalog.publish_run("run1", [gold_file("run1")], "2024-01")
    catalog.start_run("run2", "batch1")
    # Make the third write (marking the run SUCCEEDED) fail.
    catalog._db.execute(
        "CREATE TRIGGER boom BEFORE UPDATE OF status ON run"
        " WHEN NEW.status = 'SUCCEEDED' BEGIN SELECT RAISE(ABORT, 'boom'); END"
    )
 
    with pytest.raises(sqlite3.IntegrityError):
        catalog.publish_run("run2", [gold_file("run2")], "2024-01")
 
    # Only run1's file is recorded and run2's file insert was thrown away.
    rows = catalog._db.execute("SELECT run_id FROM output_file").fetchall()
    assert len(rows) == 1
    assert rows[0][0] == "run1"
 
    official = catalog._db.execute("SELECT run_id FROM publication").fetchone()[0]
    assert official == "run1"
    assert catalog.get_run("run2")["status"] == "RUNNING"
 
 
def test_failed_run_files_are_never_listed(catalog):
    start(catalog, "run1")
    catalog.fail_run("run1", "RECONCILIATION")
    assert catalog.get_run("run1")["error_code"] == "RECONCILIATION"
    assert catalog.find_published_batch(SOURCE, "2024-01") is None
    assert catalog.published_files(SOURCE, "2024-01", "2024-12", "gold","monthly_carrier") == {}
 
 
def test_finished_run_cannot_be_changed(catalog):
    start(catalog, "run1")
    catalog.skip_run("run1")
    with pytest.raises(LakeError):
        catalog.fail_run("run1", "ERROR")
    with pytest.raises(LakeError):
        catalog.publish_run("run1", [], "2024-01")
    with pytest.raises(LakeError):
        catalog.record_reference_hashes("run1", {"carriers.csv": "ab" * 32})

def test_reference_hashes_are_saved_with_the_run(catalog):
    start(catalog, "run1")
    assert catalog.get_run("run1")["reference_hashes"] == {}

    hashes = {"carriers.csv": "ab" * 32, "airports.csv": "cd" * 32}
    catalog.record_reference_hashes("run1", hashes)

    assert catalog.get_run("run1")["reference_hashes"] == hashes

    # still there after the run is published.
    catalog.publish_run("run1", [gold_file("run1")], "2024-01")
    assert catalog.get_run("run1")["reference_hashes"] == hashes
 
 
def test_crashed_runs_are_marked_interrupted(catalog):
    start(catalog, "run1")
    catalog.start_run("run2", "batch1")
    catalog.set_stage("run2", "publish")
    catalog.start_run("run3", "batch1")
    catalog.fail_run("run3", "INPUT")
 
    assert catalog.mark_interrupted_runs() == 2
    for run_id in ["run1", "run2"]:
        run = catalog.get_run(run_id)
        assert run["status"] == "FAILED"
        assert run["error_code"] == "INTERRUPTED"
    assert catalog.get_run("run3")["error_code"] == "INPUT"

def test_published_files_only_returns_the_layer_asked_for(catalog):
    # Raw, bronze and silver all use dataset "flights". Here we test to make sure that the published files method only returns the layer asked for, and not just the dataset.
    outputs = []
    for layer in ["raw", "bronze", "silver"]:
        outputs.append(
            OutputFile(
                layer=layer,
                dataset="flights",
                key=f"{layer}/flights/year=2024/month=01/run=run1/part-00001.parquet",
                sha256="ab" * 32,
                size_bytes=100,
            )
        )
    start(catalog, "run1")
    catalog.publish_run("run1", outputs, "2024-01")

    files = catalog.published_files(SOURCE, "2024-01", "2024-01", "silver", "flights")

    assert files == {
        "2024-01": ["silver/flights/year=2024/month=01/run=run1/part-00001.parquet"]
    }
 