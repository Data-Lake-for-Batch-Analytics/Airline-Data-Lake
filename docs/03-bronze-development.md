# Bronze ingestion

Bronze is implemented in src/airline_lake/ingest.py.
It preserves the Raw CSV and converts selected source fields to Parquet.

## Contract

The schema is config/schemas/flights_v1.yml. Bronze uses each field's source
name. It writes eight source columns plus batch_id, run_id, and record_id.

Schema types map to:
- date: Parquet date32
- integer: signed int64
- string: UTF-8 string
- double: float64
- boolean: float64 during Bronze; later transformation validates and converts flags

Blank cells become null, including required fields. Required source columns
must exist in the CSV header. Missing optional columns are written as null.
Nonblank strings retain their original text. Numeric/date parsing ignores
surrounding whitespace. Dates must be YYYY-MM-DD. Integer strings with a
decimal point are conversion errors; integer overflow is also rejected.

Bronze doesn't apply positivity, zero_or_one, within_requested_month,
or finite rules. These belong to the later transformation stage.

## Files and evidence

The staged local CSV is the same input preserved in Raw.
Bronze buffers at most runtime.chunk_rows accepted records and writes
part-00001.parquet using an explicit schema and Zstandard compression.

Rejected records contain original field values, source column names,
logical record ordinal, batch/run/record IDs, stage, and reason codes.
A wrong number of fields receives COLUMN_COUNT. Broken CSV quoting or
encoding fails the stage without claiming complete counts.

Record IDs use the original logical data-record ordinal. Blank physical
lines are ignored; quoted multiline fields remain one record.

Bronze output:
bronze/table=flights/year=YYYY/month=MM/run=RUN_ID/part-00001.parquet

Bronze quarantine:
quarantine/run=RUN_ID/stage=bronze/rejected.jsonl

An empty quarantine file is written for a run without rejected records.
Source records = Bronze records + parse-rejected records.
Several reasons on one record still count as one rejected record.

write_bronze writes local files and returns counts, reasons, and warnings.
ingest uploads closed files and adds OutputFile entries to StageResult.
Neither function publishes a month or updates the catalog.
An all-rejected input retains Raw and quarantine evidence but ingest fails.
Retries use a new run ID; matching Raw content may be reused.

## Tests

Run from the repository root:


```bash
python -m pytest tests/test_ingest.py -q
```
---

This writes a small preview under var/tmp. It does not connect to Garage.
Paste this whole block into the Ubuntu terminal. The PY lines mark the beginning and end of a short Python script. They are part of the terminal command.

```bash
python - <<'PY'
from pathlib import Path

from airline_lake.config import load_config
from airline_lake.context import RunContext
from airline_lake.identity import file_sha256, make_batch_id, new_run_id
from airline_lake.ingest import load_schema, write_bronze

config = load_config()
csv_path = Path("tests/fixtures/flights_tiny.csv")
context = RunContext(
    config=config,
    run_id=new_run_id(),
    batch_id=make_batch_id(config.source.id, file_sha256(csv_path)),
    year=2024,
    month=1,
    code_version="local-bronze-preview",
    schema_version=1,
)

output_dir = config.runtime.temp_dir / context.run_id / "bronze"
result = write_bronze(context, csv_path, load_schema(config.source.schema), output_dir)

print("Counts:", result.counts)
print("Reasons:", result.reject_reasons)
print("Parquet:", output_dir / "part-00001.parquet")
print("Quarantine:", output_dir / "rejected.jsonl")
PY
```

The output should include:

Counts: {'source_records': 11, 'bronze_records': 10, 'parse_rejected_records': 1}
Reasons: {'CAST_ArrDelay': 1}