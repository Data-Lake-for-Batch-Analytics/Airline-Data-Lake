'''
General plan:
1. Ingest the Parquet file using PyArrow
2. Verify the batch and file
3. Perform validation and standardization row by row, inspecting each column separately using Pandas and a new schema to add the excess fields.
4. Use the reference labels and add to the rows accordingly based on IDs.
    4a. Use a mock static object as a cache to retrieve previously seen ID-Label pairs faster.
5. Save the validated rows into a data structure and the rejected row into a jsonl file with the rejection reason
6. Export the structure as a Parquet file with Pandas as well as the rejections jsonl file.
'''

# Copied from ingest.py, remove libraries as needed
from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import yaml

from airline_lake.context import OutputFile, RunContext, StageResult
from airline_lake.errors import (
    ConfigError,
    InputError,
    ReconciliationError,
    StorageError,
)
from airline_lake.identity import file_sha256, make_batch_id, make_record_id
from airline_lake.storage import (
    ObjectInfo,
    ObjectStore,
    layer_prefix,
    quarantine_key,
    raw_key,
)

SILVER_FILENAME = "part-0002.parquet"

def read_bronze(context: RunContext, parquet_path: Path) -> StageResult:
  parquet_path = Path(parquet_path)
  if not parquet_path.is_file():
    raise InputError(f"Input file not found: {parquet_path}")
  
  
