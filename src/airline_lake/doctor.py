"""`python -m airline_lake doctor`  proves the setup works end to end.
What it should check, in order:
  1. Settings and secrets load.
  2. Garage answers and our bucket exists.
  3. We can upload a file, download it, and get identical bytes back. (hash check)
  4. PyArrow can write a Parquet file, and DuckDB can read it straight out of
     Garage with SQL.
  5. The local folders the pipeline needs are writable.
"""
def run_doctor(config_path: str) -> int:
    print("Checking your Airline Data Lake setup...\n")
    return 1