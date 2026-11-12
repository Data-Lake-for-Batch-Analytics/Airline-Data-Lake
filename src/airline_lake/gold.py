"""Build four monthly gold summaries from one verified silver file.

write_gold() writes local Parquet, and aggregate() also uploads through ObjectStore.
Publication and duplicate-batch decisions are the pipeline/catalog's job.
"""

from __future__ import annotations

import json
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from airline_lake.context import OutputFile, RunContext, StageResult
from airline_lake.errors import ConfigError, InputError, ReconciliationError, StorageError
from airline_lake.identity import file_sha256
from airline_lake.silver import SILVER_SCHEMA
from airline_lake.storage import ObjectStore, layer_prefix

#Only these trusted column names are inserted into SQL.
DATASETS = {
    "monthly_carrier": ("carrier_id",),
    "monthly_origin_airport": ("origin_airport_id",),
    "monthly_destination_airport": ("dest_airport_id",),
    "monthly_route": ("origin_airport_id", "dest_airport_id"),
}
LABELS = {
    "carrier_id": "carrier_name",
    "origin_airport_id": "origin_airport_name",
    "dest_airport_id": "dest_airport_name",
}


def summary_sql(keys: tuple[str, ...]) -> str:
    """Share the metric definitions across the four groupings, and preserve the route direction."""
    groups = ", ".join(("year", "month", "batch_id", "run_id", *keys))
    #Silver joins one frozen label per ID. Labels describe groups, not define them.
    labels = ", ".join(f"max({LABELS[key]}) AS {LABELS[key]}" for key in keys)
    return f"""
        WITH totals AS (
            SELECT {groups}, {labels},
                count(*) AS flight_count,
                count(*) FILTER (WHERE cancelled) AS cancelled_count,
                count(*) FILTER (WHERE arrival_eligible) AS arrival_eligible_count,
                count(*) FILTER (
                    WHERE arrival_eligible AND arr_delay_minutes < 15
                ) AS ontime_arrival_count,
                coalesce(sum(arr_delay_minutes) FILTER (
                    WHERE arrival_eligible
                ), 0.0)::DOUBLE AS arrival_delay_sum,
                count(*) FILTER (WHERE NOT arrival_eligible) AS arrival_excluded_count,
                count(*) FILTER (
                    WHERE NOT cancelled AND diverted
                ) AS diverted_excluded_count,
                count(*) FILTER (
                    WHERE NOT cancelled AND NOT diverted AND arr_delay_minutes IS NULL
                ) AS missing_delay_excluded_count
            FROM flights
            GROUP BY {groups}
        )
        SELECT *,
            100.0 * cancelled_count / nullif(flight_count, 0) AS cancellation_pct,
            100.0 * ontime_arrival_count / nullif(arrival_eligible_count, 0)
                AS ontime_arrival_pct,
            arrival_delay_sum / nullif(arrival_eligible_count, 0)
                AS mean_arrival_delay_minutes
        FROM totals
        ORDER BY {groups}
    """


def write_gold(
    context: RunContext, output_dir: Path, silver_path: Path, silver_output: OutputFile
) -> StageResult:
    """Verify the Silver handoff and write four local summaries in a new directory.

    Supply the Silver descriptor returned by read_bronze(), even after downloading
    its file. DuckDB scans that single local Parquet file and uses configured
    memory/threads plus a private spill directory. No network or catalog writes.
    Local partial files may remain after failure. Retry with a fresh run directory.
    """
    silver_path, output_dir = Path(silver_path), Path(output_dir)
    if not silver_path.is_file():
        raise InputError(f"Silver file not found: {silver_path}")
    if (silver_output.layer, silver_output.dataset) != ("silver", "flights"):
        raise InputError("Expected a Silver flights output descriptor")
    digest = file_sha256(silver_path)
    if digest != silver_output.sha256 or silver_path.stat().st_size != silver_output.size_bytes:
        raise InputError("Silver checksum or size does not match its descriptor")
    runtime = context.config.runtime
    if type(runtime.duckdb_threads) is not int or runtime.duckdb_threads <= 0:
        raise ConfigError("duckdb_threads must be a positive integer")

    result = StageResult(stage="gold")
    try:
        with pq.ParquetFile(silver_path) as source:
            if not source.schema_arrow.equals(SILVER_SCHEMA, check_metadata=False):
                raise InputError("Silver schema does not match the supported flight contract")
            rows = source.metadata.num_rows
            metadata = dict(source.schema_arrow.metadata or {})
        if rows == 0:
            raise InputError("Silver has no accepted flights")
        if silver_output.row_count is None or rows != silver_output.row_count:
            raise ReconciliationError("Silver row count does not match its descriptor")
        if (
            metadata.get(b"source_id") != context.config.source.id.encode()
            or metadata.get(b"schema_version") != str(context.schema_version).encode()
        ):
            raise InputError("Silver source or schema version does not match this run")
        try:
            hashes = json.loads(metadata[b"reference_hashes"])
        except (KeyError, ValueError, UnicodeError) as exc:
            raise InputError("Silver reference hashes are missing or invalid") from exc
        if not isinstance(hashes, dict) or not all(
            isinstance(k, str) and isinstance(v, str) for k, v in hashes.items()
        ):
            raise InputError("Silver reference hashes must map filenames to hashes")
        result.reference_hashes = hashes
        metadata.update({
            b"code_version": context.code_version.encode(),
            b"silver_sha256": digest.encode(),
        })
        result.counts["silver_records"] = rows
        output_dir.mkdir(parents=True, exist_ok=False)
        spill = output_dir / "duckdb_tmp"
        spill.mkdir()
        with duckdb.connect(config={
            "memory_limit": runtime.duckdb_memory_limit,
            "threads": runtime.duckdb_threads,
            "temp_directory": str(spill),
        }) as db:
            #Disable directory-derived partition columns: Silver already stores year/month.
            db.read_parquet(str(silver_path), hive_partitioning=False).create_view("flights")
            invalid = db.execute("""
                SELECT count(*) FROM flights
                WHERE batch_id IS DISTINCT FROM ? OR run_id IS DISTINCT FROM ?
                   OR year IS DISTINCT FROM ? OR month IS DISTINCT FROM ?
                   OR year(flight_date) IS DISTINCT FROM year
                   OR month(flight_date) IS DISTINCT FROM month
                   OR (arr_delay_minutes IS NOT NULL AND NOT isfinite(arr_delay_minutes))
                   OR arrival_eligible IS DISTINCT FROM
                       (NOT cancelled AND NOT diverted AND arr_delay_minutes IS NOT NULL)
            """, [context.batch_id, context.run_id, context.year, context.month]).fetchone()[0]
            if invalid:
                raise InputError("Silver lineage, period, or arrival eligibility is inconsistent")

            for dataset, keys in DATASETS.items():
                #Only the grouped result enters Python, and flight rows stay in DuckDB.
                table = db.execute(summary_sql(keys)).to_arrow_table()
                records = table.to_pylist()
                if sum(r["flight_count"] for r in records) != rows:
                    raise ReconciliationError(f"{dataset}: flight counts do not match Silver")
                for row in records:
                    excluded = (row["cancelled_count"] + row["diverted_excluded_count"]
                                + row["missing_delay_excluded_count"])
                    if (
                        excluded != row["arrival_excluded_count"]
                        or row["flight_count"] != excluded + row["arrival_eligible_count"]
                    ):
                        raise ReconciliationError(f"{dataset}: exclusion counts do not reconcile")
                path = output_dir / f"{dataset}.parquet"
                pq.write_table(table.replace_schema_metadata(metadata), path, compression="zstd")
                with pq.ParquetFile(path) as saved:
                    if saved.metadata.num_rows != table.num_rows:
                        raise ReconciliationError(f"{dataset}: saved row count differs")
                result.counts[f"{dataset}_rows"] = table.num_rows
    except (OSError, pa.ArrowException, duckdb.Error) as exc:
        raise StorageError(f"Could not build Gold in {output_dir}: {exc}") from exc

    #Prevent changed input from being reported as a successful local stage.
    if file_sha256(silver_path) != digest:
        raise InputError("Silver input changed during Gold processing")
    return result


def aggregate(context: RunContext, silver_path: Path, silver_output: OutputFile) -> StageResult:
    """Build and verify all four outputs before uploading any of them.

    Return verified Garage descriptors for later publication. A later upload
    failure can leave earlier objects, and it must not be treated as a published run.
    """
    output_dir = context.config.runtime.temp_dir / context.run_id / "gold"
    result = write_gold(context, output_dir, silver_path, silver_output)
    store = ObjectStore(context.config.storage)
    for dataset in DATASETS:
        key = layer_prefix("gold", dataset, context.year, context.month, context.run_id)
        key += "part-00001.parquet"
        info = store.put_file(output_dir / f"{dataset}.parquet", key)
        result.files.append(OutputFile(
            layer="gold", dataset=dataset, key=key, sha256=info.sha256,
            size_bytes=info.size_bytes, row_count=result.counts[f"{dataset}_rows"],
        ))
    return result