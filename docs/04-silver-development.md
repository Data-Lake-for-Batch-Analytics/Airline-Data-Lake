# Silver development

Silver reads typed Bronze flights, applies business rules, adds carrier/airport
labels, and writes the fields Gold needs. The implementation stays in silver.py
to match the current branch. It reuses the existing entry point and helper names.

## Files and responsibilities

| Function | What it does |
| --- | --- |
| `read_bronze(context, bronze_path, bronze_output)` | Verifies the expected Bronze file, builds Silver locally, and uploads completed outputs. |
| `write_silver(context, output_dir, bronze_path)` | Reads chunks, validates and labels rows, writes local files, and reconciles counts. No Garage connection. |
| `validate_table(table, context)` | Splits a chunk into accepted rows and `(row, reasons)` rejection pairs. |
| `find_reason(row, context)` | Applies the row rules once, so rejection explanations cannot drift from validation. |
| `add_labels(table, schema, carrier_pairs, airport_pairs)` | Renames fields, joins labels, converts flags, and derives eligibility and year/month. |
| `load_reference(path, snapshot_path)` | Checks one local reference CSV, saves its exact bytes, and returns a lookup plus its hash. |
| `json_values(row)` | Converts typed values into valid JSON rejection evidence. |
| `upload_reference(...)` | Preserves a reference version in Garage or verifies and reuses the same version. |

The validation uses ordinary loops and dictionaries. PyArrow still reads and
writes batches, so the entire monthly flight file is not loaded into memory.
The small reference tables are loaded once per run. There is no network download
inside Silver processing and no new package dependency.

## Bronze handoff

The batch ID identifies the original CSV bytes. Do not create a new batch ID by
hashing Bronze Parquet. Use the same RunContext across the stages in one attempt.

The third argument of read_bronze is now required: pass the Bronze OutputFile
that ingest returned. It holds the expected Parquet checksum, size, and row count.
If the input was downloaded from Garage, pass that downloaded path with the same
descriptor. Silver also checks the Bronze schema, source/version metadata, and
row lineage. Record IDs keep their original order and gaps caused by Bronze rejects.

```python
bronze_result = ingest(context, csv_path)
bronze_output = next(file for file in bronze_result.files if file.layer == "bronze")
bronze_path = context.config.runtime.temp_dir / context.run_id / "bronze" / BRONZE_FILENAME
silver_result = read_bronze(context, bronze_path, bronze_output)
```

The pipeline will own this sequence. Its current stub is not implemented by
this change. The local write_silver helper does not authenticate input against
an OutputFile; normal ingestion uses read_bronze for that additional verification.

## Validation rules

| Input | Result |
| --- | --- |
| Missing date, missing/nonpositive ID, flag other than 0 or 1 | Reject the row with reasons. |
| NaN or infinity in a present delay | Reject the row. |
| Date outside the requested year/month | Fail the whole batch, as required by the design document. |
| Missing arrival delay | Keep the flight; it is not arrival-eligible. |
| Negative arrival delay | Keep it: the flight arrived early. |
| Cancelled or diverted flight | Keep it for analysis, but exclude it from arrival metrics. |
| Delay of 15, 95, or more minutes | Keep it arrival-eligible; it is not on time. |
| Unknown reference ID | Keep the flight with a null label; count and warn about the unmatched record. |
| Missing/empty/invalid reference file or duplicate reference ID | Fail the stage before derived uploads. |
| Wrong input checksum, schema, metadata, or lineage | Fail the stage. |

Apparently repeated flight rows are preserved; this stage does not invent a
business deduplication key. Distinct original records keep distinct record IDs.

The row rules implement the existing version-1 flight contract. The source
column names and output schema are explicit in the module, matching the current
project style. If the approved contract changes, update Silver and its tests
together rather than expecting arbitrary schema files to define new behavior.

## Reference setup

Put real BTS lookup snapshots in the configured source.reference_dir, currently:

```text
data/reference/carriers.csv
data/reference/airports.csv
```

Each CSV needs `Code` and `Description` headers, positive integer Code values,
nonblank descriptions, and unique IDs. Other uniquely named columns may be
present. UTF-8 (with or without BOM) and Windows-1252 exports are supported.
The carrier Code must correspond to DOT_ID_Reporting_Airline, and airport Code
must correspond to OriginAirportID/DestAirportID, not display codes such as ATL.

The existing data/reference/label_refs.md contains the two source links your
teammate selected. Open those links, save the downloaded CSVs with the names
above, and inspect their headers before a real monthly run. Extract a ZIP first
if the download is compressed. Source retrieval happens before processing.

The CSVs under tests/fixtures/references contain deliberately fictional labels.
Tests point to those files explicitly. Do not copy them into data/reference
or use them as real analytical reference data. Runtime data/reference CSVs are
already excluded by the project's .gitignore; test fixtures are committed.

Silver hashes the exact bytes it parsed and keeps a local copy under the run's
Silver folder. Normal uploads also preserve these bytes at:

```text
references/kind=carrier/version=<sha256>/source.csv
references/kind=airport/version=<sha256>/source.csv
```

An existing reference object is reused only after its hash matches. The run
result and Parquet metadata include `reference_hashes`, keyed by local filename.
The pipeline can later save this mapping in the catalog when that API is added.
The current catalog ZIP has the column but not a method to write it; Silver
does not bypass Catalog with direct SQL.

## Files and counts

Successful Silver processing uploads:

```text
silver/table=flights/year=YYYY/month=MM/run=<run_id>/flights.parquet
quarantine/run=<run_id>/stage=silver/rejected.jsonl
```

There is one Silver Parquet file per run. Each accepted chunk becomes a row group
inside it. The filename is now flights.parquet; it does not encode a stage number.
Bronze retains its existing filename and output layout.

Each quarantine line contains the original typed Bronze row, batch/run/record
IDs, original record position, stage, and all rejection reasons. Dates are
written as ISO text. NaN and infinities are written as text such as "nan" or
"inf", because standard JSON has no corresponding numeric values. Raw still
preserves the exact original CSV text. Several bad fields on one row count as
one rejected record, with several reasons.

The returned counts include:

```text
bronze_records
silver_records
rejected_silver_records
arrival_eligible_count
arrival_excluded_count
unmatched_carrier_records
unmatched_origin_airport_records
unmatched_dest_airport_records
```

Unmatched counts count affected accepted records for each label role; they are
not unique-ID counts. One flight can contribute to several unmatched counts.

The writer checks:

```text
bronze_records = silver_records + rejected_silver_records
Parquet rows = silver_records
silver_records = arrival_eligible_count + arrival_excluded_count
```

Use a new run ID and new output directory for a retry. A previous directory
cannot be reused, so old quarantine records are never appended to a new attempt.
Local partial files and earlier uploads may remain after an error. They are
not automatically a published month. If all rows are rejected, read_bronze
preserves reference/quarantine evidence and raises without uploading Silver.

## Contract for Gold

Silver has 17 columns:

| Columns | Type / meaning |
| --- | --- |
| flight_date | Required date, within the requested period. |
| carrier_id, origin_airport_id, dest_airport_id | Required int64 grouping keys. |
| flight_number | Optional string; not a unique flight key. |
| cancelled, diverted | Required Booleans. |
| arr_delay_minutes | Optional float64; finite when present, may be negative. |
| batch_id, run_id, record_id | Required original lineage strings. |
| arrival_eligible | Required Boolean: not cancelled, not diverted, delay present. |
| carrier_name, origin_airport_name, dest_airport_name | Optional descriptive strings. |
| year, month | Required int32 values derived from flight_date. |

Use IDs as grouping keys even when labels are missing. Gold's cancellation
denominator is all accepted Silver flights. Its arrival denominator is only
arrival_eligible flights. Among eligible flights, a delay below 15 minutes is
on time. Average delay uses signed values. A zero denominator should produce
null in Gold. Do not average monthly percentages to calculate annual percentages.

The original tiny fixture should produce:

```text
11 Raw records -> 10 Bronze records + 1 Bronze rejection
10 Bronze records -> 8 Silver records + 2 Silver rejections

8 accepted flights, 1 cancelled, 1 diverted
5 eligible arrivals, 3 on time, signed delay sum 112 minutes
3 excluded arrivals: 1 cancelled, 1 diverted, 1 missing delay
Cancellation rate: 12.5%
On-time rate: 60%
Mean signed arrival delay: 22.4 minutes
```

Gold must calculate its summaries from these accepted Silver records. The unit
test calculates these fixture metrics independently to protect this handoff;
it does not implement the future Gold module.

For publication, the pipeline gathers Bronze, Silver, and future Gold
OutputFile descriptors and calls Catalog only after all required stages pass.
Silver's flight descriptor uses layer="silver", dataset="flights". Reference
descriptors use layer="references". Catalog's layer-and-dataset lookup supports
these descriptors. Keys remain Garage object keys; ObjectStore.uri can turn
them into full s3://bucket/... URIs for a future query adapter.

## Tests

```bash
python -m pytest tests/test_silver.py -q
python -m pytest tests/test_ingest.py tests/test_identity.py tests/test_silver.py -q
RUN_GARAGE_TESTS=1 python -m pytest tests/test_garage_integration.py -m integration -v
```

There are 22 Silver test cases, including parametrized inputs. They check the
fixture handoff, boundary rules, strict JSON quarantine, invalid input/reference
data, unknown labels, all-valid/all-rejected input, retry protection, source
changes, reference reuse, and upload failures. They use local fixture references
and in-memory storage. No unit test downloads references or contacts Garage.

The Garage file keeps the two existing tests and adds one full Bronze-to-Silver
upload/download test. It uses a fresh _test/<UUID>/ prefix for every object,
including reference snapshots, and deletes only its registered keys afterward.
It uses fictional reference fixtures, not production reference objects.

Local verification of this package: 117 passed (95 existing + 22 Silver), three
Garage tests skipped without opt-in. The new real Garage test must be run in
the configured Ubuntu environment. A separate in-memory catalog check confirmed
that combined Bronze/Silver descriptors and counts work with the supplied catalog
API and that a Silver/flights lookup returns only the Silver file.