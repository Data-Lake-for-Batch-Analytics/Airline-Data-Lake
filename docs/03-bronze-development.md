# Raw and Bronze ingestion

`ingest.py` owns two steps: keeping the original CSV in Raw and converting its
selected columns into Bronze. The file is named after the operation; the
results and rejection records use the layer names `raw` and `bronze`.

## Reading the module

Start with `ingest()`, which coordinates storage and conversion. Next read
`write_bronze()`, which does the CSV-to-Parquet work. The remaining functions
handle Raw reuse, configuration, headers, schemas, rows, and individual values.

| Function | Responsibility |
| --- | --- |
| `ingest()` | Verify the input batch, keep Raw, build local outputs, upload quarantine and Bronze. |
| `write_bronze()` | Stream CSV records into local Parquet and JSONL files and reconcile counts. |
| `upload_raw()` | Upload the unchanged input or verify that existing Raw bytes are identical. |
| `load_schema()` | Read YAML and reject unsupported or incomplete configuration. |
| `check_header()` | Require a usable header, unique names, required columns, and at least one record. |
| `build_bronze_schema()` | Map source column names to Arrow types and add lineage columns. |
| `convert_row()` | Convert selected values, collect all conversion reasons, and add record IDs. |
| `convert_value()` | Convert one text value without applying business rules. |

`write_bronze()` and successful `ingest()` calls return `StageResult(stage="bronze")`.
The temporary result used for Raw reuse warnings is `StageResult(stage="raw")`.
The final Bronze result also includes the Raw file descriptor so callers know
which input produced the output. `OutputFile.layer` identifies each individual
file's layer. A future pipeline should use these layer names consistently.

## What Bronze does

- Keep the eight schema source names; do not rename them to canonical names.
- Keep only those eight columns in Parquet and add `batch_id`, `run_id`, and `record_id`.
- Store strings as strings, integers as signed 64-bit integers, dates as dates,
  and both doubles and boolean flags as 64-bit floats.
- Convert missing or whitespace-only cells to null. A required header does not
  make its cell values required in Bronze.
- Fill absent optional columns with null; fail when a required header is absent.
- Preserve spaces and leading zeros in nonblank strings. Trim dates and numbers
  before parsing. Dates must use `YYYY-MM-DD` after trimming.
- Reject a row when a selected value cannot be converted, or its column count
  does not match the header.

Bronze does not check requested-month membership, positive IDs, valid 0/1 flags,
finite delays, reference tables, or other business rules. For example, a blank
carrier ID and a numeric flag of 2 reach the later transformation step. An ID
larger than int64 does not, because it cannot fit in the chosen storage type.

## Rejections and counts

Each quarantine line contains the original values, source column names, record
position, IDs, stage, and reasons. Extra source columns are kept in Raw and in
rejected-row evidence, but not in Bronze. For a row with the wrong number of
values, quarantine stores the values as a list rather than guessing their names.

One rejected row can have several reasons but counts only once. Record IDs use
the original data-record position, including rejected records. Blank physical
lines do not get IDs. A quoted value containing a newline is still one record.

After processing:

```text
source_records = bronze_records + parse_rejected_records
Parquet row count = bronze_records
```

The tiny fixture has 11 source records: 10 enter Bronze and one is quarantined
with `CAST_ArrDelay`. The invalid flag and missing carrier are left for transform.

## Why there is one part file

`BRONZE_FILENAME` is `part-00001.parquet`. There is one such file per run, under
that run's own output path. A buffer of `chunk_rows` accepted records becomes a
row group inside this file; it does not create a new numbered file. We do not
need a multi-file numbering scheme until the writer actually produces multiple
files per run. The filename constant keeps local writing and upload naming aligned.

## Input checks and failures

The header is checked before processing, then read again during processing.
Another process could replace or edit the file between those reads. The second
header check detects that case. The zero-record check catches a file that loses
all data rows between those reads. Tests reproduce both situations.

Ingestion also hashes the input before and after conversion. This detects
ordinary changes before derived outputs are uploaded, but it is not a file lock.
The caller must still provide a stable staged input.

Malformed CSV, invalid encoding, configuration errors, writing errors, and count
mismatches stop the run. A malformed file does not return complete success counts.
Local partial files may remain for inspection. If every record is rejected, Raw
and quarantine are kept, but no Bronze file is uploaded. A local empty Parquet
file can exist in that case.

Use a fresh run ID for a retry. The old output directory is never overwritten.
An identical Raw object is reused after checking its hash. Existing Raw with
different bytes causes an error rather than being replaced.

Raw, quarantine, and Bronze uploads happen separately. An upload failure can
leave previously uploaded objects behind. This module does not mark the run as
published; final publication belongs in the pipeline/catalog work.

## Why quarantine requires a stage

Call `quarantine_key(run_id, stage="bronze")` for Bronze rejection evidence. The
path is `quarantine/run=<run_id>/stage=bronze/rejected.jsonl`. A later transformation
step can use its own layer name, such as `silver`, under the same run. There is
no default stage because the caller knows which step rejected the data.

## Testing on Ubuntu

From the repository root, activate your existing environment:

```bash
source .venv/bin/activate
python -m pytest tests/test_ingest.py tests/test_identity.py -q
```

The unit tests use real temporary CSV, Parquet, and JSONL files. Only the storage
dependency is replaced with an in-memory fake. That makes it possible to test
upload failures and retries without changing a running Garage service.

`tmp_path` gives each test its own folder. `monkeypatch` temporarily replaces a
dependency and restores it after the test. `parametrize` runs the same test for
several inputs. Longer tests explain the setup, simulated failure, and expected
result in their docstrings and comments.

Real storage needs a separate integration check. When Garage is running and your
existing local credentials are configured, run:

```bash
RUN_GARAGE_TESTS=1 python -m pytest tests/test_garage_integration.py -m integration -q
```

The first integration test uploads and downloads a CSV. The second runs Bronze
ingestion against Garage and downloads Raw, Bronze, and quarantine to verify
their hashes, row counts, lineage, and rejection contents.

Both tests use a unique `_test/<random ID>/` path. The Bronze test redirects only
the destination paths; conversion and Garage operations remain real. All three
output keys are known before ingestion begins. Cleanup attempts to delete only
those exact keys, even if an upload fails after reaching Garage. It does not
delete normal pipeline outputs or reset the bucket. Cleanup failures fail the
test and report the affected test paths. A forcibly terminated test process may
leave its isolated test objects behind.

Ordinary `pytest` runs skip these tests unless `RUN_GARAGE_TESTS=1` is set. This
explicit switch applies to the existing roundtrip test as well as the new test.
If a CI job needs real Garage coverage, give that job the same switch.