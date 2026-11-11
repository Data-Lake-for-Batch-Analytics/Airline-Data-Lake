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

The current pipeline.py and ingest/query CLI paths are still stubs. This change
provides a callable Gold stage and the local walkthrough below. Wiring the full
batch command and catalog-backed query interface remains integration work.

## Local walkthrough

Run this from the repository root with the project's virtual environment active.
It uses the existing tiny flight fixture and fictional reference labels, leaves
inspectable files under var/tmp, and requires neither Garage nor a catalog.
The demo-only Silver descriptor is not a claim that the file was uploaded.

```bash
python - <<'PY'
from dataclasses import replace
from pathlib import Path

import duckdb

from airline_lake.config import load_config
from airline_lake.context import OutputFile, RunContext
from airline_lake.gold import write_gold
from airline_lake.identity import file_sha256, make_batch_id, new_run_id
from airline_lake.ingest import BRONZE_FILENAME, load_schema, write_bronze
from airline_lake.silver import SILVER_FILENAME, write_silver

config = load_config()
config = replace(
    config,
    source=replace(config.source, reference_dir=Path("tests/fixtures/references")),
)
csv_path = Path("tests/fixtures/flights_tiny.csv")
fields = load_schema(config.source.schema)
context = RunContext(
    config, new_run_id(), make_batch_id(config.source.id, file_sha256(csv_path)),
    2024, 1, "local-demo", 1,
)
work = config.runtime.temp_dir / context.run_id
write_bronze(context, csv_path, fields, work / "bronze")
silver = write_silver(context, work / "silver", work / "bronze" / BRONZE_FILENAME)
path = work / "silver" / SILVER_FILENAME
descriptor = OutputFile(
    "silver", "flights", "local-demo-only", file_sha256(path),
    path.stat().st_size, silver.counts["silver_records"],
)
result = write_gold(context, work / "gold", path, descriptor)
print("Gold files:", work / "gold")
print("Counts:", result.counts)

with duckdb.connect() as db:
    db.read_parquet(
        str(work / "gold/monthly_carrier.parquet"), hive_partitioning=False
    ).create_view("monthly_carrier")
    print(db.sql("""
        SELECT carrier_id, carrier_name, flight_count, cancelled_count,
               arrival_eligible_count, arrival_excluded_count,
               cancellation_pct, ontime_arrival_pct, mean_arrival_delay_minutes
        FROM monthly_carrier ORDER BY carrier_id
    """).fetchall())
    print("Overall (flights, cancellation %, on-time %, mean delay):", db.sql("""
        SELECT sum(flight_count),
               100.0 * sum(cancelled_count) / nullif(sum(flight_count), 0),
               100.0 * sum(ontime_arrival_count) / nullif(sum(arrival_eligible_count), 0),
               sum(arrival_delay_sum) / nullif(sum(arrival_eligible_count), 0)
        FROM monthly_carrier
    """).fetchone())
PY
```

Expected: 8 Silver flights and 3 rows in each of the four Gold files. The overall
tuple is (8, 12.5, 60.0, 22.4). Labels in this walkthrough are test labels.
The printed run ID is new each time. "local-demo" is a demo version marker, and
normal processing should supply the actual Git commit through RunContext.

The second query also shows how to combine periods: sum counts and delay sums
before dividing, rather than averaging monthly percentages. When querying
multiple months, load only the files selected by the catalog for those months,
not every historical run. Group by carrier_id if retaining carrier-level results.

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