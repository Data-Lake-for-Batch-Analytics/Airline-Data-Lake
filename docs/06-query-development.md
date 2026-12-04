# Query development

The query command reads published monthly Gold results through the
SQLite catalog. It downloads the selected objects from Garage into
a temporary directory and reads them with DuckDB.

## Supported choices

- carrier_summary: monthly_carrier
- origin_airport_summary: monthly_origin_airport
- destination_airport_summary: monthly_destination_airport
- route_summary: monthly_route

The date range is inclusive. Every requested month must have a
publication for the chosen dataset. Missing months produce an error.

Without --out, the command displays a preview of up to 20 rows.
With --out, it exports every selected row and column to CSV.
Existing output files are preserved. Choose a new filename to
repeat an export.

Results retain their monthly grouping and existing Gold calculations.
The command does not combine monthly percentages, change publications,
or create processing runs. Temporary downloads are removed afterward.

Use the same configuration that was used to publish the data.
In particular, fixture demonstrations use var/demo.yml and its
separate demonstration catalog.

## Testing

Run:
python -m pytest tests/test_query.py -ra

The 13 cases cover all four dataset choices, month selection,
CSV export, screen preview, invalid arguments, missing publications,
missing catalogs, existing output files, and unreadable objects.
SQLite and Parquet processing are real. Garage downloads are substituted.

Also verify the command against a published batch in the real Garage
environment before describing the complete feature as demonstrated.