# Gold development

Gold turns accepted Silver flights into four monthly summaries. It implements
the metrics in SDD section 5.2 and SRS FR-07/FR-08. It uses the existing DuckDB,
PyArrow, storage adapter, and stage result classes. No new dependency is needed.

## Files and functions

- `src/airline_lake/gold.py`: input checks, shared aggregation SQL, local Parquet
  output, and verified uploads.
- `tests/test_gold.py`: small fixture checks, failure cases, catalog handoff,
  and an optional real Garage round trip.
- `summary_sql(keys)` generates the same metric expressions for each grouping.
  Its column names come only from the module's fixed dataset definitions.
- `write_gold(context, output_dir, silver_path, silver_output)` verifies one
  Silver file and writes four local files. It does not contact Garage.
- `aggregate(context, silver_path, silver_output)` calls the local writer,
  uploads the completed files, and returns their OutputFile descriptors.

Use the same RunContext throughout one processing attempt. The input descriptor
comes from Silver's read_bronze result and supplies the expected checksum,
size, and row count. Gold also checks the Silver schema, source/version metadata,
period, batch/run IDs, finite delays, and arrival-eligibility rule. Empty input
fails. Gold does not clean rows again, deduplicate flights, or create quarantine.

## Outputs and metric rules

Each dataset includes year, month, batch_id, run_id, its grouping IDs, descriptive
labels, and every measure below. Unknown labels remain null; IDs define groups.

| Dataset | Grouping IDs |
| --- | --- |
| monthly_carrier | carrier_id |
| monthly_origin_airport | origin_airport_id |
| monthly_destination_airport | dest_airport_id |
| monthly_route | origin_airport_id and dest_airport_id, in that order |

Origin summaries describe flights departing from an airport, but their delay
measure is still arrival delay. Destination summaries describe flights arriving
at that airport. A-to-B and B-to-A are separate routes.

| Measure | Definition |
| --- | --- |
| flight_count | All accepted Silver flights in the group. |
| cancelled_count | Cancelled flights; also the first exclusion category. |
| arrival_eligible_count | Not cancelled, not diverted, and arrival delay present. |
| ontime_arrival_count | Eligible flights with arrival delay below 15 minutes. |
| arrival_delay_sum | Sum of signed delays over eligible flights. |
| arrival_excluded_count | All flights outside the arrival denominator. |
| diverted_excluded_count | Diverted flights that were not cancelled. |
| missing_delay_excluded_count | Missing delay, neither cancelled nor diverted. |
| cancellation_pct | 100 * cancelled_count / flight_count. |
| ontime_arrival_pct | 100 * ontime_arrival_count / arrival_eligible_count. |
| mean_arrival_delay_minutes | arrival_delay_sum / arrival_eligible_count. |

Cancellation, diversion, and missing-delay exclusions are mutually exclusive,
in that priority order. They sum to arrival_excluded_count. Early arrivals keep
negative delays, and exactly 15 minutes is late but still eligible. Percentages use
a 0-100 scale. With no eligible flights, the delay sum is 0 and both arrival
ratios are null. Individual missing delays are never filled with zero.

For each complete dataset, summed flight_count must equal the Silver row count.
Within each group, eligible plus excluded must equal flight_count. The same
flights appear in all four datasets, so do not add totals across those datasets.

Local files are named `<dataset>.parquet`. Uploads use:
`gold/table=<dataset>/year=YYYY/month=MM/run=<run_id>/part-00001.parquet`.

Files use Zstandard compression. Parquet metadata retains Silver's source,
schema, and reference hashes, records Gold's code version, and adds silver_sha256.
StageResult returns these reference hashes and counts for silver_records and
each <dataset>_rows. The local writer leaves result.files empty. Aggregate fills
it with verified uploaded descriptors.

DuckDB uses the configured memory limit and thread count, with a private spill
directory under the Gold output folder. Only grouped results are brought into
Python. Real monthly and annual performance still needs measurement.

## Handoff and publication

After Silver finishes, the caller uses its returned descriptor:

```python
from airline_lake.gold import aggregate
from airline_lake.silver import SILVER_FILENAME

silver_output = next(
    file for file in silver_result.files
    if file.layer == "silver" and file.dataset == "flights"
)
silver_path = context.config.runtime.temp_dir / context.run_id / "silver" / SILVER_FILENAME
gold_result = aggregate(context, silver_path, silver_output)
```

This example assumes an existing context and successful silver_result. A
downloaded copy of that same Silver object also works with the same descriptor.

All four local files are checked before uploads begin. ObjectStore verifies
each uploaded file. An upload error propagates to the caller. Already-uploaded
objects can remain, but they are not automatically published.

The pipeline must collect all required stage descriptors, finish reconciliation
and the run report, record reference hashes through Catalog.record_reference_hashes,
then call Catalog.publish_run once with the complete manifest. Gold does not
publish by itself. Retrying requires a fresh run ID and new output directories;
Gold refuses to overwrite an existing local output directory.

The ingest CLI calls `pipeline.run_batch`, which connects `ingest()`,
`read_bronze()`, and `aggregate()`. The pipeline handles batch locking,
duplicate-input checks, output verification, manifest generation, and
catalog publication. A completed publication returns `SUCCEEDED`.

The `status` command reads the recorded processing status. The `query`
command retrieves published Gold results for display or CSV export.
See [Query development](06-query-development.md) for query options and usage.

## Running from the CLI

From the repository root, activate the virtual environment and use the existing
command with a supported CSV and its reporting month:

```bash
python -m airline_lake ingest --file data/incoming/2024-01.csv --period 2024-01
```

Replace the example filename with your actual file. Garage must be running,
.env must contain valid storage credentials, and source.reference_dir must
contain the carrier and airport CSVs described in the Silver guide.

pipeline.run_batch creates one context and calls the existing ingest(),
read_bronze(), and aggregate() functions in order. Ingestion preserves Raw;
Bronze, Silver, and Gold build local files and upload through the storage adapter.
Their checks and calculations stay in the existing stage modules.

A successful command prints `SUCCEEDED`, the run and batch IDs, processing
counts, rejection reasons, warnings, the report location, and an `outputs`
mapping containing the stored object keys. Local Gold files remain under
`var/tmp/<run_id>/gold`.

Repeating an identical published input returns `SKIPPED` without rerunning
the processing stages. The response includes `published_run_id`, which
identifies the run that produced the published outputs. Different input
content for an already published month produces a conflict.

The batch lock prevents concurrent processing when commands use the same
lock path. Failures stop the command with a nonzero exit code and can
leave diagnostic files or uploaded objects from earlier stages. Those
files do not become an official publication unless processing and
publication succeed. The current stages support the version-1 flight
contract.

The code version comes from Git and marks tracked edits as dirty. ZIP checkouts
without Git report unversioned. Commit the code used for a recorded demo so its
revision is identifiable.

### Small presentation example

Use a separate configuration for fictional reference fixtures. Create a copy:

```bash
mkdir -p var
cp config/project.yml var/demo.yml
```

In `var/demo.yml`, change these existing settings, leaving the
other values unchanged:

- `source.reference_dir`: `tests/fixtures/references`
- `catalog.path`: `var/demo-catalog.sqlite`
- `catalog.lock_path`: `var/demo-pipeline.lock`

Then run:

```bash
python -m airline_lake --config var/demo.yml ingest --file tests/fixtures/flights_tiny.csv --period 2024-01
```

This command uploads the fixture outputs to Garage and publishes
them in the separate demonstration catalog. Use this configuration
for the fixture so it does not occupy a real monthly publication
in the normal catalog.

Expected counts: 11 source records, 10 Bronze records, 1 Bronze rejection,
8 Silver records, and 2 Silver rejections. Each Gold dataset has 3 rows.
Overall metrics are 12.5% cancellations, 60% on-time eligible arrivals, and
22.4 minutes mean signed arrival delay. These are fixture results, not a real
monthly BTS performance report.

To inspect the local carrier output, replace `RUN_ID` below with the
successful run's `run_id`. If ingestion returned `SKIPPED`, use
`published_run_id` instead. This command requires that run's local
Parquet file to still exist. The `query` command can retrieve the
published results from Garage if the local copy is unavailable.

```bash
python -c "import duckdb, sys; duckdb.read_parquet(sys.argv[1], hive_partitioning=False).project('carrier_id, flight_count, cancellation_pct, ontime_arrival_pct, mean_arrival_delay_minutes').show()" var/tmp/RUN_ID/gold/monthly_carrier.parquet
```

### Pipeline checks

```bash
python -m pytest tests/test_pipeline.py -q
```

Seven cases check CLI-to-Gold processing and publication, invalid periods,
a month mismatch, retrying after correcting the month, duplicate-input
skipping, and Gold failure handling. They also check the uploaded manifest
and the status command.

These tests use real processing functions and SQLite, with temporary
catalog, lock, and working-file paths. Garage storage is replaced with
an in-memory substitute. The CLI walkthrough provides a separate check
against the real Garage service.

## Tests

```bash
python -m pytest tests/test_gold.py -m "not integration" -q
python -m pytest -m "not integration" -q
```

Fourteen local test cases cover the four groupings and independent expected
metrics, signed delays, the 15-minute boundary, disjoint exclusions, zero
denominators, reverse routes, null labels, bad handoffs, retry protection,
upload failure, and the existing catalog API. SQL and Parquet processing are
real, and Garage uploads are replaced in the local tests.

With Garage running and .env configured, run the optional upload/download test:

```bash
RUN_GARAGE_TESTS=1 python -m pytest tests/test_gold.py -m integration -v
```

It uploads four files under a unique _test prefix, checks downloaded hashes and
row counts, and removes only its own objects. It does not change catalog
publications. This real-service test must pass in the development environment
before claiming the Garage path has been verified.