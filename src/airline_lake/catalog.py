"""
This file holds the record of what happened: which
files the program has already seen, every attempt to process them, which output files each
attempt produced, and which attempt is the official one for each month.

The four tables:
  batch        one row per unique input file
  run          one row per attempt, has a status RUNNING -> VERIFYING -> (SUCCEEDED | FAILED | SKIPPED)
  output_file  one row per verified file a run produced
  publication  one row per month: which run is official

How saving works: each execute() call makes a change, but the
change is only saved to the file when we call commit(). If something goes
wrong before commit(), rollback() throws away every change since the last
commit. publish_run() relies on this to make its three writes all-or-nothing.
"""

from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

from airline_lake.context import OutputFile
from airline_lake.errors import InputError, LakeError, PeriodConflictError

SCHEMA = """
CREATE TABLE IF NOT EXISTS batch (
    batch_id       TEXT PRIMARY KEY,
    source_id      TEXT NOT NULL,
    file_sha256    TEXT NOT NULL,
    period         TEXT NOT NULL,           -- YYYY-MM
    raw_uri        TEXT,
    original_name  TEXT,
    bytes          INTEGER,
    UNIQUE (source_id, file_sha256)
);

CREATE TABLE IF NOT EXISTS run (
    run_id            TEXT PRIMARY KEY,
    batch_id          TEXT REFERENCES batch (batch_id),
    status            TEXT NOT NULL CHECK (status IN
                          ('RUNNING', 'VERIFYING', 'SUCCEEDED', 'FAILED', 'SKIPPED')),
    stage             TEXT,
    started_utc       TEXT NOT NULL,
    ended_utc         TEXT,
    code_commit       TEXT,
    config_hash       TEXT,
    schema_version    INTEGER,
    reference_hashes  TEXT,                 -- JSON: {file name: sha256}
    counts            TEXT,                 -- JSON: {"bronze_records": 540123, ...}
    report_uri        TEXT,
    error_code        TEXT
);

CREATE TABLE IF NOT EXISTS output_file (
    run_id          TEXT NOT NULL REFERENCES run (run_id),
    object_uri      TEXT NOT NULL,          -- bucket key, not s3://
    layer           TEXT NOT NULL,
    dataset         TEXT NOT NULL,
    sha256          TEXT NOT NULL,
    bytes           INTEGER NOT NULL,
    row_count       INTEGER,
    schema_version  INTEGER,
    PRIMARY KEY (run_id, object_uri)
);

CREATE TABLE IF NOT EXISTS publication (
    source_id      TEXT NOT NULL,
    period         TEXT NOT NULL,
    run_id         TEXT NOT NULL REFERENCES run (run_id),
    committed_utc  TEXT NOT NULL,
    PRIMARY KEY (source_id, period)
);
"""

# A run with one of these statuses has not finished yet.
UNFINISHED_STATUSES = ["RUNNING", "VERIFYING"]


def now_utc() -> str:
    """The current time in UTC as text, EX: '2024-02-01T09:30:00+00:00'."""
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def counts_to_json(counts: dict | None) -> str | None:
    """Turn a counts dictionary into text for the counts column."""
    if counts:
        return json.dumps(counts)
    else:
        return None


class Catalog:
    def __init__(self, path: Path):
        path = Path(path)

        # Make sure the folder exists. ":memory:" is SQLite's name
        # for a throwaway database that is never written to disk. Good for tests.
        if str(path) != ":memory:":
            path.parent.mkdir(parents=True, exist_ok=True)

        self._db = sqlite3.connect(path)

        # Lets us read a column by name, like row["batch_id"].
        self._db.row_factory = sqlite3.Row

        # Ignores REFERENCES rules unless this is switched on.
        self._db.execute("PRAGMA foreign_keys = ON")

        # Create any of the four tables that do not exist yet using the schema from above.
        self._db.executescript(SCHEMA)

    def close(self) -> None:
        self._db.close()

    #Batch Methods

    def register_batch(
        self,
        batch_id: str,
        source_id: str,
        file_sha256: str,
        period: str,
        raw_uri: str | None = None,
        original_name: str | None = None,
        size_bytes: int | None = None,
    ) -> None:
        """Remember an input file. Seeing the same file again (a retry) is
        fine; the original row is kept.

        The same file under a different month is refused once that file has
        been published. If it has never been published, every earlier attempt
        failed, so the operator is correcting a mistyped month: move the batch
        to the new month and carry on."""
        existing = self._db.execute(
            "SELECT period FROM batch WHERE batch_id = ?",(batch_id,),).fetchone()

        if existing is not None:
            if existing["period"] == period:
                #Same file for the same month is a retry, so keep the row and continue.
                return

            if self._batch_is_published(batch_id):
                # InputError (exit code 2): the operator supplied the wrong period.
                raise InputError(
                    f"This file was already registered for {existing['period']}, not {period}, "
                    f"and it is published there"
                )

            # Nothing was ever published from this file, so the earlier month
            # was a mistake. Fix the month and the raw location.
            self._db.execute(
                "UPDATE batch SET period = ?, raw_uri = ? WHERE batch_id = ?",
                (period, raw_uri, batch_id),
            )
            self._db.commit()
            return

        self._db.execute(
            """
            INSERT INTO batch
                (batch_id, source_id, file_sha256, period, raw_uri, original_name, bytes)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (batch_id, source_id, file_sha256, period, raw_uri, original_name, size_bytes),
        )
        self._db.commit()

    def _batch_is_published(self, batch_id: str) -> bool:
        """True if any month's publication points at a run of this batch."""
        row = self._db.execute(
            """
            SELECT 1
            FROM publication
            JOIN run ON run.run_id = publication.run_id
            WHERE run.batch_id = ?
            LIMIT 1
            """,
            (batch_id,),).fetchone()
        return row is not None

    def get_publication(self, source_id: str, period: str) -> dict | None:
        """The publication row for this month ({run_id, committed_utc}), or None."""
        row = self._db.execute(
            "SELECT run_id, committed_utc FROM publication WHERE source_id = ? AND period = ?",
            (source_id, period),).fetchone()
        return None if row is None else dict(row)

    def find_published_batch(self, source_id: str, period: str) -> str | None:
        """batch_id currently published for this month, or None."""
        row = self._db.execute(
            """
            SELECT run.batch_id
            FROM publication
            JOIN run ON run.run_id = publication.run_id
            WHERE publication.source_id = ? AND publication.period = ?
            """,
            (source_id, period),).fetchone()

        if row is None:
            return None
        else:
            return row["batch_id"]

    #Runs Methods

    def start_run(
        self,
        run_id: str,
        batch_id: str | None = None,
        code_commit: str | None = None,
        config_hash: str | None = None,
        schema_version: int | None = None,
    ) -> None:
        self._db.execute(
            """
            INSERT INTO run
                (run_id, batch_id, status, stage, started_utc,
                 code_commit, config_hash, schema_version)
            VALUES (?, ?, 'RUNNING', 'preflight', ?, ?, ?, ?)
            """,
            (run_id, batch_id, now_utc(), code_commit, config_hash, schema_version),
        )
        self._db.commit()

    def link_batch(self, run_id: str, batch_id: str) -> None:
        """Attach a run to its input file once the file has been hashed.
        A run starts without a batch so that an unreadable
        file still leaves a FAILED run behind. register_batch() must come first."""
        self._require_unfinished_run(run_id)

        self._db.execute(
            "UPDATE run SET batch_id = ? WHERE run_id = ?",
            (batch_id, run_id),
        )
        self._db.commit()

    def set_stage(self, run_id: str, stage: str) -> None:
        """Note which stage the run reached, so `status` can show where a
        failed run stopped. 'verify' and 'publish' also move the run to VERIFYING."""
        self._require_unfinished_run(run_id)

        if stage in ("verify", "publish"):
            status = "VERIFYING"
        else:
            status = "RUNNING"

        self._db.execute(
            "UPDATE run SET stage = ?, status = ? WHERE run_id = ?",
            (stage, status, run_id),
        )
        self._db.commit()

    def skip_run(self, run_id: str) -> None:
        """The same file is already published for this month."""
        self._require_unfinished_run(run_id)

        self._db.execute(
            "UPDATE run SET status = 'SKIPPED', ended_utc = ? WHERE run_id = ?",
            (now_utc(), run_id),
        )
        self._db.commit()

    def fail_run(self, run_id: str, error_code: str, counts: dict | None = None) -> None:
        self._require_unfinished_run(run_id)

        self._db.execute(
            """
            UPDATE run
            SET status = 'FAILED', ended_utc = ?, error_code = ?, counts = ?
            WHERE run_id = ?
            """,
            (now_utc(), error_code, counts_to_json(counts), run_id),
        )
        self._db.commit()

    def record_reference_hashes(self, run_id: str, reference_hashes: dict[str, str]) -> None:
        """Save which lookup files this run used, as {file name: sha256},
        e.g. {"carriers.csv": "ab12...", "airports.csv": "cd34..."}.
        Call it once the transform stage has hashed the reference files, so
        any silver or gold number can be traced to the exact lookups."""
        self._require_unfinished_run(run_id)

        self._db.execute(
            "UPDATE run SET reference_hashes = ? WHERE run_id = ?",
            (json.dumps(reference_hashes), run_id),
        )
        self._db.commit()

    def publish_run(
        self,
        run_id: str,
        outputs: list[OutputFile],
        period: str,
        counts: dict | None = None,
        report_uri: str | None = None,
        schema_version: int | None = None,
    ) -> None:
        """In one transaction: insert output_file rows, point the specified months publication at
        this run, mark the run SUCCEEDED. Either all three happen or none do,
        so a crash here leaves the previous publication untouched."""
        run = self._require_unfinished_run(run_id)

        if run["batch_id"] is None:
            raise LakeError(f"Run {run_id} has no batch and cannot be published")

        batch = self._db.execute(
            "SELECT source_id, period FROM batch WHERE batch_id = ?",
            (run["batch_id"],),).fetchone()
        source_id = batch["source_id"]

        # Read a batch's registered month too so if it doesn't match, it raises an error.
        if batch["period"] != period:
            raise LakeError(
                f"Run {run_id} processed a file for {batch['period']}, "
                f"so it cannot be published as {period}"
            )
        
        #A check to make sure that a different file for the same month won't be replaced. Although I think this is impossible because we should have a check far before this earlier in the pipeline.
        published_batch = self.find_published_batch(source_id, period)
        if published_batch is not None and published_batch != run["batch_id"]:
            raise PeriodConflictError(
                f"A different file is already published for {period}; "
                f"run {run_id} was not published."
            )

        try:
            # Write 1: one output_file row per file this run produced.
            for output in outputs:
                self._db.execute(
                    """
                    INSERT INTO output_file
                        (run_id, object_uri, layer, dataset, sha256,
                         bytes, row_count, schema_version)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        run_id,
                        output.key,
                        output.layer,
                        output.dataset,
                        output.sha256,
                        output.size_bytes,
                        output.row_count,
                        schema_version,
                    ),
                )

            # Write 2: make this run the official one for the month. If the
            # month already has a publication row, replace its run_id.
            existing_publication = self._db.execute(
                "SELECT run_id FROM publication WHERE source_id = ? AND period = ?",
                (source_id, period),).fetchone()

            if existing_publication is None:
                self._db.execute(
                    """
                    INSERT INTO publication (source_id, period, run_id, committed_utc)
                    VALUES (?, ?, ?, ?)
                    """,
                    (source_id, period, run_id, now_utc()),
                )
            else:
                self._db.execute(
                    """
                    UPDATE publication
                    SET run_id = ?, committed_utc = ?
                    WHERE source_id = ? AND period = ?
                    """,
                    (run_id, now_utc(), source_id, period),
                )

            # Write 3: mark the run as finished successfully.
            self._db.execute(
                """
                UPDATE run
                SET status = 'SUCCEEDED', stage = 'publish', ended_utc = ?,
                    counts = ?, report_uri = ?
                WHERE run_id = ?
                """,
                (now_utc(), counts_to_json(counts), report_uri, run_id),
            )

            # Now save the changes to the file.
            self._db.commit()

        except Exception:
            # If something failed part-way through: throw away every write above.
            self._db.rollback()
            raise

    def mark_interrupted_runs(self) -> int:
        """Call at startup after taking the lock. Any run still RUNNING or
        VERIFYING was killed mid-way, so mark it FAILED. Returns how many."""
        result = self._db.execute(
            """
            UPDATE run
            SET status = 'FAILED', error_code = 'INTERRUPTED', ended_utc = ?
            WHERE status IN ('RUNNING', 'VERIFYING')
            """,
            (now_utc(),),
        )
        self._db.commit()

        # rowcount is how many rows the UPDATE changed.
        return result.rowcount

    #Reading (status and query commands) Methods

    def get_run(self, run_id: str) -> dict | None:
        row = self._db.execute(
            "SELECT * FROM run WHERE run_id = ?",
            (run_id,),).fetchone()

        if row is None:
            return None

        run = dict(row)

        # The counts column is stored as JSON text and needs to be turned back into a dict.
        if run["counts"]:
            run["counts"] = json.loads(run["counts"])
        else:
            run["counts"] = {}

        # reference_hashes is stored the same way.
        if run["reference_hashes"]:
            run["reference_hashes"] = json.loads(run["reference_hashes"])
        else:
            run["reference_hashes"] = {}

        return run

    def published_files(
        self, source_id: str, period_from: str, period_to: str, layer: str, dataset: str) -> dict[str, list[str]]:
        """{period: [object_uri, ...]} for the official run of each month in
        the range. query.py hands these lists to DuckDB. This is what
        allows DuckDB to know what files to read for the dataset.

        Both layer and dataset are needed: raw, bronze and silver all use
        dataset "flights", so the dataset alone would mix the three."""
        rows = self._db.execute(
            """
            SELECT publication.period, output_file.object_uri
            FROM publication
            JOIN output_file ON output_file.run_id = publication.run_id
            WHERE publication.source_id = ?
              AND publication.period BETWEEN ? AND ?
              AND output_file.layer = ?
              AND output_file.dataset = ?
            ORDER BY publication.period, output_file.object_uri
            """,
            (source_id, period_from, period_to, layer, dataset),).fetchall()

        files = {}
        for row in rows:
            period = row["period"]
            if period not in files:
                files[period] = []
            files[period].append(row["object_uri"])

        return files

    #Helper Method

    def _require_unfinished_run(self, run_id: str) -> dict:
        """Return the run, or raise if it does not exist or has already
        finished. A finished run (SUCCEEDED, FAILED or SKIPPED) can't be changed again."""
        run = self.get_run(run_id)

        if run is None:
            raise LakeError(f"Run {run_id} does not exist")

        if run["status"] not in UNFINISHED_STATUSES:
            raise LakeError(f"Run {run_id} has already finished ({run['status']})")

        return run

