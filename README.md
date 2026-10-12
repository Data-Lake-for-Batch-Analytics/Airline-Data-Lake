# Airline Operations Data Lake (SP-114)

A batch pipeline that takes monthly U.S. flight records (CSV files from the
Bureau of Transportation Statistics), stores them safely, cleans them, and
produces summary tables you can query with SQL.

**Stack:** Python · Garage · Parquet · DuckDB · SQLite · Docker

## Quick start (after the one-time setup in the guide)

```bash
docker compose up -d              # start Garage
source .venv/bin/activate         # switch on the Python environment
python -m airline_lake doctor     # confirm everything works
pytest                            # run the tests
```

## What is in this repository

```
compose.yaml              Starts Garage in Docker
garage/garage.toml        Garage's settings
.env.example              Template for your private .env
config/project.yml        Pipeline settings
config/schemas/           Which CSV columns we need and their types
scripts/make-env.sh       Generates your .env with random secrets
src/airline_lake/         The Python package - one file per pipeline stage
  sql/                    Saved SQL queries (empty for now)
tests/                    Tests, plus a tiny hand-checkable sample file
data/                     Your downloaded CSVs go here
var/                      Catalog database and temp files
```

Each stub file opens with a plain-English description of what it must do.

## Rules

- Never commit `.env`, anything in `data/`, or anything in `var/`.
- One branch per piece of work; merge through a pull request.
- Run `pytest` and `ruff check src tests` before pushing.
- Please use `first_second` for file naming. The underscore helps for readability while still being compatible with arg passing and file directories.